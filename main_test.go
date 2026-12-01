package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	webpush "github.com/SherClockHolmes/webpush-go"
	bolt "go.etcd.io/bbolt"
)

// ---- DB setup ----

func setupTestDB(t *testing.T) func() {
	t.Helper()
	if err := initDB(filepath.Join(t.TempDir(), "test.db")); err != nil {
		t.Fatalf("initDB: %v", err)
	}
	return func() {
		db.Close()
		db = nil
	}
}

func mustInitTemplates(t *testing.T) {
	t.Helper()
	if profileTmpl != nil {
		return
	}
	if err := initTemplates(); err != nil {
		t.Fatalf("initTemplates: %v", err)
	}
}

// ---- Request builders ----

func postJSON(t *testing.T, path string, body interface{}) *http.Request {
	t.Helper()
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(body); err != nil {
		t.Fatalf("postJSON encode: %v", err)
	}
	r := httptest.NewRequest("POST", path, &buf)
	r.Header.Set("Content-Type", "application/json")
	return r
}

func withBrowserEndpoint(r *http.Request, endpoint string) *http.Request {
	r.Header.Set("X-Browser-Endpoint", endpoint)
	return r
}

func withPathValue(r *http.Request, key, val string) *http.Request {
	r.SetPathValue(key, val)
	return r
}

// ---- Response helpers ----

func serve(handler http.HandlerFunc, r *http.Request) *httptest.ResponseRecorder {
	rr := httptest.NewRecorder()
	handler(rr, r)
	return rr
}

func assertStatus(t *testing.T, rr *httptest.ResponseRecorder, want int) {
	t.Helper()
	if rr.Code != want {
		t.Errorf("status = %d, want %d; body: %s", rr.Code, want, rr.Body.String())
	}
}

func decodeJSON(t *testing.T, rr *httptest.ResponseRecorder, v interface{}) {
	t.Helper()
	if err := json.NewDecoder(rr.Body).Decode(v); err != nil {
		t.Fatalf("decodeJSON: %v (body: %s)", err, rr.Body.String())
	}
}

// ---- DB fixtures ----

func fixtureRegistered(t *testing.T, username string) (subToken, endpoint string) {
	t.Helper()
	tok, err := generateToken()
	if err != nil {
		t.Fatalf("generateToken: %v", err)
	}
	endpoint = "https://push.test/" + username + "/" + tok
	err = db.Update(func(tx *bolt.Tx) error {
		homeData, _ := json.Marshal(homeRecord{CreatedAt: time.Now()})
		if err := tx.Bucket(bucketHomes).Put([]byte(username), homeData); err != nil {
			return err
		}
		subData, _ := json.Marshal(subRecord{
			Sub:       webpush.Subscription{Endpoint: endpoint},
			Username:  username,
			Label:     "Test Browser",
			CreatedAt: time.Now(),
		})
		if err := tx.Bucket(bucketSubs).Put([]byte(tok), subData); err != nil {
			return err
		}
		return tx.Bucket(bucketEndpIdx).Put([]byte(endpoint), []byte(tok))
	})
	if err != nil {
		t.Fatalf("fixtureRegistered: %v", err)
	}
	return tok, endpoint
}

func fixtureEndpoint(t *testing.T, username, subToken string) string {
	t.Helper()
	tok, err := generateToken()
	if err != nil {
		t.Fatalf("generateToken: %v", err)
	}
	ep := sendEndpRecord{
		Name:          "Test Endpoint",
		Username:      username,
		BrowserTokens: []string{subToken},
		CreatedAt:     time.Now(),
		Config:        EndpointConfig{Msg: FieldConfig{Override: true, Value: "Hello World"}},
	}
	epData, _ := json.Marshal(ep)
	if err := db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketSendEndps).Put([]byte(tok), epData)
	}); err != nil {
		t.Fatalf("fixtureEndpoint: %v", err)
	}
	return tok
}

// fixtureForm inserts a form-only record directly into the DB and returns
// (endpointToken, formToken). It mirrors what handleCreateForm does.
func fixtureForm(t *testing.T, username, subToken string) (endpToken, formToken string) {
	t.Helper()
	var err error
	endpToken, err = generateToken()
	if err != nil {
		t.Fatalf("generateToken: %v", err)
	}
	formToken, err = generateToken()
	if err != nil {
		t.Fatalf("generateToken: %v", err)
	}
	ep := sendEndpRecord{
		Name:          "Test Form",
		Username:      username,
		BrowserTokens: []string{subToken},
		CreatedAt:     time.Now(),
		FormOnly:      true,
		FormToken:     formToken,
		Config:        EndpointConfig{Msg: FieldConfig{Override: true, Value: "Hello World"}},
	}
	epData, _ := json.Marshal(ep)
	if err := db.Update(func(tx *bolt.Tx) error {
		if err := tx.Bucket(bucketFormTokens).Put(formBucketKey(username, formToken), []byte(endpToken)); err != nil {
			return err
		}
		return tx.Bucket(bucketSendEndps).Put([]byte(endpToken), epData)
	}); err != nil {
		t.Fatalf("fixtureForm: %v", err)
	}
	return endpToken, formToken
}

// ---- webpush mock ----

type mockSendCall struct {
	Payload []byte
	Sub     *webpush.Subscription
	Opts    *webpush.Options
}

type mockSendRecorder struct {
	mu         sync.Mutex
	calls      []mockSendCall
	statusCode int
}

func (m *mockSendRecorder) send(payload []byte, sub *webpush.Subscription, opts *webpush.Options) (*http.Response, error) {
	m.mu.Lock()
	m.calls = append(m.calls, mockSendCall{payload, sub, opts})
	m.mu.Unlock()
	return &http.Response{
		StatusCode: m.statusCode,
		Body:       io.NopCloser(strings.NewReader("")),
	}, nil
}

func installMockSend(t *testing.T, statusCode int) (*mockSendRecorder, func()) {
	t.Helper()
	orig := sendNotification
	rec := &mockSendRecorder{statusCode: statusCode}
	sendNotification = rec.send
	return rec, func() { sendNotification = orig }
}

// ===== Handler tests =====

// ---- handleRegister ----

func TestHandleRegister_Success(t *testing.T) {
	defer setupTestDB(t)()

	r := postJSON(t, "/api/register", map[string]string{"username": "alice"})
	rr := serve(handleRegister, r)
	assertStatus(t, rr, 201)

	var resp map[string]string
	decodeJSON(t, rr, &resp)
	if resp["publicKey"] == "" {
		t.Error("publicKey should be non-empty")
	}
	if resp["setupToken"] == "" {
		t.Error("setupToken should be non-empty")
	}

	// Profile exists in DB; no browser registered yet
	db.View(func(tx *bolt.Tx) error {
		data := tx.Bucket(bucketHomes).Get([]byte("alice"))
		if data == nil {
			t.Error("homes[alice] missing")
			return nil
		}
		var home homeRecord
		if err := json.Unmarshal(data, &home); err != nil {
			t.Errorf("unmarshal homeRecord: %v", err)
			return nil
		}
		if home.VAPIDPublicKey == "" {
			t.Error("VAPIDPublicKey not stored in homeRecord")
		}
		if home.VAPIDPrivateKey == "" {
			t.Error("VAPIDPrivateKey not stored in homeRecord")
		}
		if home.SetupToken == "" {
			t.Error("SetupToken not stored in homeRecord")
		}
		return nil
	})
}

func TestHandleRegister_DuplicateUsername(t *testing.T) {
	defer setupTestDB(t)()
	fixtureRegistered(t, "alice")

	r := postJSON(t, "/api/register", map[string]string{"username": "alice"})
	rr := serve(handleRegister, r)
	assertStatus(t, rr, 409)
	if !strings.Contains(rr.Body.String(), "already taken") {
		t.Errorf("unexpected body: %s", rr.Body.String())
	}
}

func TestHandleRegister_InvalidUsername(t *testing.T) {
	defer setupTestDB(t)()

	for _, username := range []string{"a", "user name", "user.name"} {
		r := postJSON(t, "/api/register", map[string]string{"username": username})
		rr := serve(handleRegister, r)
		assertStatus(t, rr, 400)
	}
}

func TestHandleRegister_MalformedJSON(t *testing.T) {
	defer setupTestDB(t)()

	r := httptest.NewRequest("POST", "/api/register", strings.NewReader("not json"))
	r.Header.Set("Content-Type", "application/json")
	rr := serve(handleRegister, r)
	assertStatus(t, rr, 400)
}

func TestHandleRegister_EmptyUsernameGetsRandom(t *testing.T) {
	defer setupTestDB(t)()

	r := postJSON(t, "/api/register", map[string]string{})
	rr := serve(handleRegister, r)
	assertStatus(t, rr, 201)

	var resp map[string]string
	decodeJSON(t, rr, &resp)
	name := resp["username"]
	if name == "" {
		t.Fatal("username should be populated in response")
	}
	if !validUsername(name) {
		t.Errorf("assigned username %q does not pass validUsername", name)
	}
	if !strings.Contains(name, "-") {
		t.Errorf("expected adjective-noun-NN format, got %q", name)
	}
	db.View(func(tx *bolt.Tx) error {
		if tx.Bucket(bucketHomes).Get([]byte(name)) == nil {
			t.Errorf("home record not created for %q", name)
		}
		return nil
	})
}

// ---- handleRenameProfile ----

func TestHandleRenameProfile_Success(t *testing.T) {
	defer setupTestDB(t)()
	subToken, endpoint := fixtureRegistered(t, "alice")
	_, formToken := fixtureForm(t, "alice", subToken)

	r := postJSON(t, "/api/profile/alice", map[string]string{"username": "alicia"})
	r.Method = "PATCH"
	withPathValue(r, "username", "alice")
	withBrowserEndpoint(r, endpoint)
	rr := serve(handleRenameProfile, r)
	assertStatus(t, rr, 200)

	var resp map[string]string
	decodeJSON(t, rr, &resp)
	if resp["username"] != "alicia" || resp["profile_url"] != "/alicia" {
		t.Errorf("unexpected response: %+v", resp)
	}

	db.View(func(tx *bolt.Tx) error {
		if tx.Bucket(bucketHomes).Get([]byte("alice")) != nil {
			t.Error("old home record should be removed")
		}
		if tx.Bucket(bucketHomes).Get([]byte("alicia")) == nil {
			t.Error("new home record should exist")
		}
		subData := tx.Bucket(bucketSubs).Get([]byte(subToken))
		var s subRecord
		json.Unmarshal(subData, &s)
		if s.Username != "alicia" {
			t.Errorf("sub username = %q, want alicia", s.Username)
		}
		if tx.Bucket(bucketFormTokens).Get(formBucketKey("alice", formToken)) != nil {
			t.Error("old form token mapping should be removed")
		}
		if tx.Bucket(bucketFormTokens).Get(formBucketKey("alicia", formToken)) == nil {
			t.Error("new form token mapping should exist")
		}
		found := false
		tx.Bucket(bucketSendEndps).ForEach(func(_, v []byte) error {
			var ep sendEndpRecord
			json.Unmarshal(v, &ep)
			if ep.Username == "alicia" {
				found = true
			}
			if ep.Username == "alice" {
				t.Error("endpoint still references old username")
			}
			return nil
		})
		if !found {
			t.Error("no endpoint with new username found")
		}
		return nil
	})
}

func TestHandleRenameProfile_Conflict(t *testing.T) {
	defer setupTestDB(t)()
	_, endpoint := fixtureRegistered(t, "alice")
	fixtureRegistered(t, "bob")

	r := postJSON(t, "/api/profile/alice", map[string]string{"username": "bob"})
	r.Method = "PATCH"
	withPathValue(r, "username", "alice")
	withBrowserEndpoint(r, endpoint)
	rr := serve(handleRenameProfile, r)
	assertStatus(t, rr, 409)
}

func TestHandleRenameProfile_InvalidName(t *testing.T) {
	defer setupTestDB(t)()
	_, endpoint := fixtureRegistered(t, "alice")

	for _, bad := range []string{"a", "bad name", "admin", ""} {
		r := postJSON(t, "/api/profile/alice", map[string]string{"username": bad})
		r.Method = "PATCH"
		withPathValue(r, "username", "alice")
		withBrowserEndpoint(r, endpoint)
		rr := serve(handleRenameProfile, r)
		assertStatus(t, rr, 400)
	}
}

func TestHandleRenameProfile_Unauthorized(t *testing.T) {
	defer setupTestDB(t)()
	fixtureRegistered(t, "alice")

	r := postJSON(t, "/api/profile/alice", map[string]string{"username": "alicia"})
	r.Method = "PATCH"
	withPathValue(r, "username", "alice")
	rr := serve(handleRenameProfile, r)
	assertStatus(t, rr, 403)
}

// ---- handleCompleteSetup ----

func TestHandleCompleteSetup_Success(t *testing.T) {
	defer setupTestDB(t)()

	// Step 1: claim username
	r1 := postJSON(t, "/api/register", map[string]string{"username": "alice"})
	rr1 := serve(handleRegister, r1)
	assertStatus(t, rr1, 201)
	var claimResp map[string]string
	decodeJSON(t, rr1, &claimResp)

	// Step 2: complete setup
	r2 := postJSON(t, "/api/profile/alice/complete-setup", map[string]interface{}{
		"subscription": map[string]string{"endpoint": "https://push.test/ep1"},
		"setupToken":   claimResp["setupToken"],
	})
	withPathValue(r2, "username", "alice")
	rr2 := serve(handleCompleteSetup, r2)
	assertStatus(t, rr2, 200)

	var resp map[string]string
	decodeJSON(t, rr2, &resp)
	if resp["username"] != "alice" {
		t.Errorf("username = %q, want alice", resp["username"])
	}

	// Browser now in DB; setup token cleared
	db.View(func(tx *bolt.Tx) error {
		if tx.Bucket(bucketEndpIdx).Get([]byte("https://push.test/ep1")) == nil {
			t.Error("endpoint not in index after complete-setup")
		}
		data := tx.Bucket(bucketHomes).Get([]byte("alice"))
		if data == nil {
			t.Fatal("homeRecord missing")
		}
		var home homeRecord
		json.Unmarshal(data, &home)
		if home.SetupToken != "" {
			t.Error("SetupToken should be cleared after complete-setup")
		}
		return nil
	})
}

func TestHandleCompleteSetup_InvalidToken(t *testing.T) {
	defer setupTestDB(t)()

	r1 := postJSON(t, "/api/register", map[string]string{"username": "alice"})
	assertStatus(t, serve(handleRegister, r1), 201)

	r2 := postJSON(t, "/api/profile/alice/complete-setup", map[string]interface{}{
		"subscription": map[string]string{"endpoint": "https://push.test/ep1"},
		"setupToken":   "wrongtoken",
	})
	withPathValue(r2, "username", "alice")
	rr2 := serve(handleCompleteSetup, r2)
	assertStatus(t, rr2, 400)
	if !strings.Contains(rr2.Body.String(), "invalid") {
		t.Errorf("expected 'invalid' in body, got: %s", rr2.Body.String())
	}
}

func TestHandleCompleteSetup_TokenUsedOnce(t *testing.T) {
	defer setupTestDB(t)()

	r1 := postJSON(t, "/api/register", map[string]string{"username": "alice"})
	rr1 := serve(handleRegister, r1)
	assertStatus(t, rr1, 201)
	var claimResp map[string]string
	decodeJSON(t, rr1, &claimResp)

	// First call succeeds
	r2 := postJSON(t, "/", map[string]interface{}{
		"subscription": map[string]string{"endpoint": "https://push.test/ep1"},
		"setupToken":   claimResp["setupToken"],
	})
	withPathValue(r2, "username", "alice")
	assertStatus(t, serve(handleCompleteSetup, r2), 200)

	// Second call with same token fails
	r3 := postJSON(t, "/", map[string]interface{}{
		"subscription": map[string]string{"endpoint": "https://push.test/ep2"},
		"setupToken":   claimResp["setupToken"],
	})
	withPathValue(r3, "username", "alice")
	rr3 := serve(handleCompleteSetup, r3)
	assertStatus(t, rr3, 400)
}

func TestHandleCompleteSetup_DuplicateEndpoint(t *testing.T) {
	defer setupTestDB(t)()
	_, existingEndpoint := fixtureRegistered(t, "bob")

	r1 := postJSON(t, "/api/register", map[string]string{"username": "alice"})
	rr1 := serve(handleRegister, r1)
	assertStatus(t, rr1, 201)
	var claimResp map[string]string
	decodeJSON(t, rr1, &claimResp)

	r2 := postJSON(t, "/", map[string]interface{}{
		"subscription": map[string]string{"endpoint": existingEndpoint},
		"setupToken":   claimResp["setupToken"],
	})
	withPathValue(r2, "username", "alice")
	rr2 := serve(handleCompleteSetup, r2)
	assertStatus(t, rr2, 409)
}

func TestHandleCompleteSetup_MissingFields(t *testing.T) {
	defer setupTestDB(t)()

	r1 := postJSON(t, "/api/register", map[string]string{"username": "alice"})
	rr1 := serve(handleRegister, r1)
	assertStatus(t, rr1, 201)
	var claimResp map[string]string
	decodeJSON(t, rr1, &claimResp)

	// Missing setupToken
	r2 := postJSON(t, "/", map[string]interface{}{
		"subscription": map[string]string{"endpoint": "https://push.test/ep1"},
	})
	withPathValue(r2, "username", "alice")
	assertStatus(t, serve(handleCompleteSetup, r2), 400)

	// Missing endpoint
	r3 := postJSON(t, "/", map[string]interface{}{
		"setupToken": claimResp["setupToken"],
	})
	withPathValue(r3, "username", "alice")
	assertStatus(t, serve(handleCompleteSetup, r3), 400)
}

func TestHandleRegister_EachProfileGetsUniqueVAPIDKeys(t *testing.T) {
	defer setupTestDB(t)()

	r1 := postJSON(t, "/api/register", map[string]string{"username": "alice"})
	rr1 := serve(handleRegister, r1)
	assertStatus(t, rr1, 201)
	var resp1 map[string]string
	decodeJSON(t, rr1, &resp1)

	r2 := postJSON(t, "/api/register", map[string]string{"username": "bob"})
	rr2 := serve(handleRegister, r2)
	assertStatus(t, rr2, 201)
	var resp2 map[string]string
	decodeJSON(t, rr2, &resp2)

	if resp1["publicKey"] == resp2["publicKey"] {
		t.Error("alice and bob should have different VAPID public keys")
	}

	// Verify DB records also differ
	var aliceKey, bobKey string
	db.View(func(tx *bolt.Tx) error {
		var h homeRecord
		json.Unmarshal(tx.Bucket(bucketHomes).Get([]byte("alice")), &h)
		aliceKey = h.VAPIDPublicKey
		json.Unmarshal(tx.Bucket(bucketHomes).Get([]byte("bob")), &h)
		bobKey = h.VAPIDPublicKey
		return nil
	})
	if aliceKey == bobKey {
		t.Error("stored VAPID public keys should differ between profiles")
	}
}

// ---- handleProfileVapidKey ----

func TestHandleProfileVapidKey_WithPerProfileKey(t *testing.T) {
	defer setupTestDB(t)()

	// Register a profile so it gets per-profile VAPID keys
	r1 := postJSON(t, "/api/register", map[string]string{"username": "alice"})
	rr1 := serve(handleRegister, r1)
	assertStatus(t, rr1, 201)
	var claimResp map[string]string
	decodeJSON(t, rr1, &claimResp)

	r := httptest.NewRequest("GET", "/api/profile/alice/vapid-public-key", nil)
	withPathValue(r, "username", "alice")
	rr := serve(handleProfileVapidKey, r)
	assertStatus(t, rr, 200)

	var resp map[string]string
	decodeJSON(t, rr, &resp)
	if resp["publicKey"] == "" {
		t.Error("publicKey should be non-empty")
	}
	// Should match the per-profile key returned at registration
	if resp["publicKey"] != claimResp["publicKey"] {
		t.Errorf("profile vapid key = %q, want %q", resp["publicKey"], claimResp["publicKey"])
	}
}

func TestHandleProfileVapidKey_FallbackToGlobal(t *testing.T) {
	defer setupTestDB(t)()
	// fixtureRegistered creates a profile without per-profile VAPID keys
	fixtureRegistered(t, "alice")

	r := httptest.NewRequest("GET", "/api/profile/alice/vapid-public-key", nil)
	withPathValue(r, "username", "alice")
	rr := serve(handleProfileVapidKey, r)
	assertStatus(t, rr, 200)

	var resp map[string]string
	decodeJSON(t, rr, &resp)
	if resp["publicKey"] != vapidPub {
		t.Errorf("expected global fallback key, got %q", resp["publicKey"])
	}
}

// ---- handleJoinKey ----

func TestHandleJoinKey_ValidCode(t *testing.T) {
	defer setupTestDB(t)()

	// Register alice with per-profile VAPID keys
	r1 := postJSON(t, "/api/register", map[string]string{"username": "alice"})
	rr1 := serve(handleRegister, r1)
	assertStatus(t, rr1, 201)
	var claimResp map[string]string
	decodeJSON(t, rr1, &claimResp)

	// Complete setup so alice has a browser (needed for link code auth)
	r2 := postJSON(t, "/", map[string]interface{}{
		"subscription": map[string]string{"endpoint": "https://push.test/alice/ep1"},
		"setupToken":   claimResp["setupToken"],
	})
	withPathValue(r2, "username", "alice")
	assertStatus(t, serve(handleCompleteSetup, r2), 200)

	// Generate a link code
	r3 := httptest.NewRequest("POST", "/api/profile/alice/link-code", nil)
	withBrowserEndpoint(r3, "https://push.test/alice/ep1")
	withPathValue(r3, "username", "alice")
	rr3 := serve(handleLinkCode, r3)
	assertStatus(t, rr3, 200)
	var codeResp map[string]interface{}
	decodeJSON(t, rr3, &codeResp)
	code := codeResp["code"].(string)

	// Fetch join key for that code
	r4 := httptest.NewRequest("GET", "/api/join-key?code="+code, nil)
	rr4 := serve(handleJoinKey, r4)
	assertStatus(t, rr4, 200)

	var keyResp map[string]string
	decodeJSON(t, rr4, &keyResp)
	if keyResp["publicKey"] == "" {
		t.Error("publicKey should be non-empty")
	}
	// Should return alice's per-profile key
	if keyResp["publicKey"] != claimResp["publicKey"] {
		t.Errorf("join key = %q, want alice's key %q", keyResp["publicKey"], claimResp["publicKey"])
	}
}

func TestHandleJoinKey_InvalidCode(t *testing.T) {
	defer setupTestDB(t)()

	r := httptest.NewRequest("GET", "/api/join-key?code=000000", nil)
	rr := serve(handleJoinKey, r)
	assertStatus(t, rr, 200) // returns global fallback, not error

	var resp map[string]string
	decodeJSON(t, rr, &resp)
	if resp["publicKey"] != vapidPub {
		t.Errorf("expected global fallback for invalid code, got %q", resp["publicKey"])
	}
}

func TestHandleJoinKey_MissingCode(t *testing.T) {
	defer setupTestDB(t)()

	r := httptest.NewRequest("GET", "/api/join-key", nil)
	rr := serve(handleJoinKey, r)
	assertStatus(t, rr, 400)
}

// ---- handleCheckBrowser ----

func TestHandleCheckBrowser_Registered(t *testing.T) {
	defer setupTestDB(t)()
	_, endpoint := fixtureRegistered(t, "alice")

	r := postJSON(t, "/api/check-browser", map[string]string{"endpoint": endpoint})
	rr := serve(handleCheckBrowser, r)
	assertStatus(t, rr, 200)

	var resp map[string]interface{}
	decodeJSON(t, rr, &resp)
	if resp["registered"] != true {
		t.Errorf("registered = %v, want true", resp["registered"])
	}
	if resp["username"] != "alice" {
		t.Errorf("username = %v, want alice", resp["username"])
	}
}

func TestHandleCheckBrowser_NotRegistered(t *testing.T) {
	defer setupTestDB(t)()

	r := postJSON(t, "/api/check-browser", map[string]string{"endpoint": "https://push.test/unknown"})
	rr := serve(handleCheckBrowser, r)
	assertStatus(t, rr, 200)

	var resp map[string]interface{}
	decodeJSON(t, rr, &resp)
	if resp["registered"] != false {
		t.Errorf("registered = %v, want false", resp["registered"])
	}
}

func TestHandleCheckBrowser_MissingEndpoint(t *testing.T) {
	defer setupTestDB(t)()

	r := postJSON(t, "/api/check-browser", map[string]string{})
	rr := serve(handleCheckBrowser, r)
	assertStatus(t, rr, 400)
}

// ---- handleRecover ----

func TestHandleRecover_Found(t *testing.T) {
	defer setupTestDB(t)()
	_, endpoint := fixtureRegistered(t, "alice")

	r := postJSON(t, "/api/recover", map[string]interface{}{
		"subscription": map[string]string{"endpoint": endpoint},
	})
	rr := serve(handleRecover, r)
	assertStatus(t, rr, 200)

	var resp map[string]string
	decodeJSON(t, rr, &resp)
	if resp["username"] != "alice" {
		t.Errorf("username = %q, want alice", resp["username"])
	}
}

func TestHandleRecover_NotFound(t *testing.T) {
	defer setupTestDB(t)()

	r := postJSON(t, "/api/recover", map[string]interface{}{
		"subscription": map[string]string{"endpoint": "https://push.test/unknown"},
	})
	rr := serve(handleRecover, r)
	assertStatus(t, rr, 404)
}

// ---- Pairing flow: handleLinkCode + handleJoin ----

func TestPairingFlow_Success(t *testing.T) {
	defer setupTestDB(t)()
	_, endpoint := fixtureRegistered(t, "alice")

	// Step 1: generate link code
	r := httptest.NewRequest("POST", "/api/profile/alice/link-code", nil)
	withBrowserEndpoint(r, endpoint)
	withPathValue(r, "username", "alice")
	rr := serve(handleLinkCode, r)
	assertStatus(t, rr, 200)

	var codeResp map[string]interface{}
	decodeJSON(t, rr, &codeResp)
	code, ok := codeResp["code"].(string)
	if !ok || len(code) != 6 {
		t.Fatalf("expected 6-digit code, got %v", codeResp["code"])
	}

	// Step 2: join with new browser
	newEndpoint := "https://push.test/alice/newbrowser"
	r2 := postJSON(t, "/api/join", map[string]interface{}{
		"subscription": map[string]string{"endpoint": newEndpoint},
		"code":         code,
	})
	rr2 := serve(handleJoin, r2)
	assertStatus(t, rr2, 200)

	var joinResp map[string]string
	decodeJSON(t, rr2, &joinResp)
	if joinResp["username"] != "alice" {
		t.Errorf("username = %q, want alice", joinResp["username"])
	}

	// Verify second browser in DB, code deleted
	db.View(func(tx *bolt.Tx) error {
		if tx.Bucket(bucketEndpIdx).Get([]byte(newEndpoint)) == nil {
			t.Error("new browser endpoint not in index")
		}
		if tx.Bucket(bucketPaircodes).Get([]byte(code)) != nil {
			t.Error("pair code should be deleted after use")
		}
		return nil
	})
}

func TestHandleLinkCode_NoAuth(t *testing.T) {
	defer setupTestDB(t)()
	fixtureRegistered(t, "alice")

	r := httptest.NewRequest("POST", "/api/profile/alice/link-code", nil)
	withPathValue(r, "username", "alice")
	rr := serve(handleLinkCode, r)
	assertStatus(t, rr, 403)
}

func TestHandleJoin_InvalidCode(t *testing.T) {
	defer setupTestDB(t)()

	r := postJSON(t, "/api/join", map[string]interface{}{
		"subscription": map[string]string{"endpoint": "https://push.test/new"},
		"code":         "000000",
	})
	rr := serve(handleJoin, r)
	assertStatus(t, rr, 400)
}

func TestHandleJoin_ExpiredCode(t *testing.T) {
	defer setupTestDB(t)()
	fixtureRegistered(t, "alice")

	// Insert expired code directly
	expired := pairCodeRecord{Username: "alice", ExpiresAt: time.Now().Add(-1 * time.Minute)}
	data, _ := json.Marshal(expired)
	db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketPaircodes).Put([]byte("123456"), data)
	})

	r := postJSON(t, "/api/join", map[string]interface{}{
		"subscription": map[string]string{"endpoint": "https://push.test/new"},
		"code":         "123456",
	})
	rr := serve(handleJoin, r)
	assertStatus(t, rr, 400)
	if !strings.Contains(rr.Body.String(), "expired") {
		t.Errorf("expected 'expired' in body, got: %s", rr.Body.String())
	}
}

// ---- handleListBrowsers ----

func TestHandleListBrowsers(t *testing.T) {
	defer setupTestDB(t)()
	subToken, endpoint := fixtureRegistered(t, "alice")

	r := httptest.NewRequest("GET", "/api/profile/alice/browsers", nil)
	withBrowserEndpoint(r, endpoint)
	withPathValue(r, "username", "alice")
	rr := serve(handleListBrowsers, r)
	assertStatus(t, rr, 200)

	var browsers []browserInfo
	decodeJSON(t, rr, &browsers)
	if len(browsers) != 1 {
		t.Fatalf("expected 1 browser, got %d", len(browsers))
	}
	if browsers[0].Token != subToken {
		t.Errorf("token = %q, want %q", browsers[0].Token, subToken)
	}
	if !browsers[0].IsCurrent {
		t.Error("expected IsCurrent=true for the authenticating browser")
	}
}

func TestHandleListBrowsers_EmptyIsArray(t *testing.T) {
	defer setupTestDB(t)()
	// Create alice with no sub via homes bucket only — but authBrowser needs a sub.
	// Instead register normally and verify empty list never returns null JSON.
	_, endpoint := fixtureRegistered(t, "alice")

	r := httptest.NewRequest("GET", "/api/profile/alice/browsers", nil)
	withBrowserEndpoint(r, endpoint)
	withPathValue(r, "username", "alice")
	rr := serve(handleListBrowsers, r)
	assertStatus(t, rr, 200)

	body := rr.Body.String()
	if strings.Contains(body, "null") {
		t.Errorf("browser list should be [] not null; got: %s", body)
	}
}

// ---- handleUpdateBrowser ----

func TestHandleUpdateBrowser_Success(t *testing.T) {
	defer setupTestDB(t)()
	subToken, endpoint := fixtureRegistered(t, "alice")

	r := postJSON(t, "/api/profile/alice/browsers/"+subToken, map[string]string{"label": "My Phone"})
	r.Method = "PATCH"
	withBrowserEndpoint(r, endpoint)
	withPathValue(r, "username", "alice")
	withPathValue(r, "subToken", subToken)
	rr := serve(handleUpdateBrowser, r)
	assertStatus(t, rr, 204)

	// Verify label updated
	db.View(func(tx *bolt.Tx) error {
		data := tx.Bucket(bucketSubs).Get([]byte(subToken))
		var sub subRecord
		json.Unmarshal(data, &sub)
		if sub.Label != "My Phone" {
			t.Errorf("label = %q, want 'My Phone'", sub.Label)
		}
		return nil
	})
}

func TestHandleUpdateBrowser_NotFound(t *testing.T) {
	defer setupTestDB(t)()
	_, endpoint := fixtureRegistered(t, "alice")

	r := postJSON(t, "/", map[string]string{"label": "x"})
	r.Method = "PATCH"
	withBrowserEndpoint(r, endpoint)
	withPathValue(r, "username", "alice")
	withPathValue(r, "subToken", "nonexistent")
	rr := serve(handleUpdateBrowser, r)
	assertStatus(t, rr, 404)
}

func TestHandleUpdateBrowser_EmptyLabel(t *testing.T) {
	defer setupTestDB(t)()
	subToken, endpoint := fixtureRegistered(t, "alice")

	r := postJSON(t, "/", map[string]string{"label": ""})
	r.Method = "PATCH"
	withBrowserEndpoint(r, endpoint)
	withPathValue(r, "username", "alice")
	withPathValue(r, "subToken", subToken)
	rr := serve(handleUpdateBrowser, r)
	assertStatus(t, rr, 400)
}

// ---- handleDeleteBrowser ----

func TestHandleDeleteBrowser_LastBrowser_DeletesProfile(t *testing.T) {
	defer setupTestDB(t)()
	subToken, endpoint := fixtureRegistered(t, "alice")
	_ = fixtureEndpoint(t, "alice", subToken)

	r := httptest.NewRequest("DELETE", "/", nil)
	withBrowserEndpoint(r, endpoint)
	withPathValue(r, "username", "alice")
	withPathValue(r, "subToken", subToken)
	rr := serve(handleDeleteBrowser, r)
	assertStatus(t, rr, 204)

	db.View(func(tx *bolt.Tx) error {
		if tx.Bucket(bucketHomes).Get([]byte("alice")) != nil {
			t.Error("alice's home should be deleted")
		}
		if tx.Bucket(bucketSubs).Get([]byte(subToken)) != nil {
			t.Error("sub should be deleted")
		}
		if tx.Bucket(bucketEndpIdx).Get([]byte(endpoint)) != nil {
			t.Error("endpoint index entry should be deleted")
		}
		return nil
	})
}

func TestHandleDeleteBrowser_NotLastBrowser_ProfileSurvives(t *testing.T) {
	defer setupTestDB(t)()
	subToken1, endpoint1 := fixtureRegistered(t, "alice")
	// Add second browser directly
	subToken2, _ := fixtureRegistered(t, "alice2")
	// Move alice2's sub to alice's account
	db.Update(func(tx *bolt.Tx) error {
		data := tx.Bucket(bucketSubs).Get([]byte(subToken2))
		var sub subRecord
		json.Unmarshal(data, &sub)
		sub.Username = "alice"
		updated, _ := json.Marshal(sub)
		return tx.Bucket(bucketSubs).Put([]byte(subToken2), updated)
	})

	r := httptest.NewRequest("DELETE", "/", nil)
	withBrowserEndpoint(r, endpoint1)
	withPathValue(r, "username", "alice")
	withPathValue(r, "subToken", subToken1)
	rr := serve(handleDeleteBrowser, r)
	assertStatus(t, rr, 204)

	db.View(func(tx *bolt.Tx) error {
		if tx.Bucket(bucketHomes).Get([]byte("alice")) == nil {
			t.Error("alice's home should survive when other browsers remain")
		}
		if tx.Bucket(bucketSubs).Get([]byte(subToken2)) == nil {
			t.Error("remaining sub should still exist")
		}
		return nil
	})
}

func TestHandleDeleteBrowser_NotFound(t *testing.T) {
	defer setupTestDB(t)()
	_, endpoint := fixtureRegistered(t, "alice")

	r := httptest.NewRequest("DELETE", "/", nil)
	withBrowserEndpoint(r, endpoint)
	withPathValue(r, "username", "alice")
	withPathValue(r, "subToken", "nonexistent")
	rr := serve(handleDeleteBrowser, r)
	assertStatus(t, rr, 404)
}

// ---- Endpoint CRUD ----

func TestEndpointCRUD(t *testing.T) {
	defer setupTestDB(t)()
	subToken, endpoint := fixtureRegistered(t, "alice")

	var endpToken string

	t.Run("create", func(t *testing.T) {
		r := httptest.NewRequest("POST", "/api/profile/alice/endpoints", nil)
		withBrowserEndpoint(r, endpoint)
		withPathValue(r, "username", "alice")
		rr := serve(handleCreateEndpoint, r)
		assertStatus(t, rr, 201)

		var info endpointInfo
		decodeJSON(t, rr, &info)
		if info.Token == "" {
			t.Fatal("expected token in response")
		}
		if info.Name != "New Endpoint" {
			t.Errorf("name = %q, want 'New Endpoint'", info.Name)
		}
		if len(info.BrowserTokens) != 1 || info.BrowserTokens[0] != subToken {
			t.Errorf("browser tokens = %v, want [%q]", info.BrowserTokens, subToken)
		}
		endpToken = info.Token
	})

	t.Run("list", func(t *testing.T) {
		r := httptest.NewRequest("GET", "/api/profile/alice/endpoints", nil)
		withBrowserEndpoint(r, endpoint)
		withPathValue(r, "username", "alice")
		rr := serve(handleListEndpoints, r)
		assertStatus(t, rr, 200)

		var eps []endpointInfo
		decodeJSON(t, rr, &eps)
		if len(eps) != 1 {
			t.Fatalf("expected 1 endpoint, got %d", len(eps))
		}
	})

	t.Run("update name", func(t *testing.T) {
		name := "Deploy Hook"
		r := postJSON(t, "/", map[string]interface{}{"name": &name})
		r.Method = "PATCH"
		withBrowserEndpoint(r, endpoint)
		withPathValue(r, "username", "alice")
		withPathValue(r, "endpointToken", endpToken)
		rr := serve(handleUpdateEndpoint, r)
		assertStatus(t, rr, 204)
	})

	t.Run("update config valid", func(t *testing.T) {
		cfg := EndpointConfig{
			Msg:           FieldConfig{Value: "alert", Override: true},
			RequestFormat: RequestFormatJSON,
			AuthType:      AuthTypeNone,
		}
		r := postJSON(t, "/", cfg)
		r.Method = "PUT"
		withBrowserEndpoint(r, endpoint)
		withPathValue(r, "username", "alice")
		withPathValue(r, "endpointToken", endpToken)
		rr := serve(handleUpdateEndpointConfig, r)
		assertStatus(t, rr, 204)
	})

	t.Run("update config invalid format", func(t *testing.T) {
		r := postJSON(t, "/", map[string]string{"request_format": "xml"})
		r.Method = "PUT"
		withBrowserEndpoint(r, endpoint)
		withPathValue(r, "username", "alice")
		withPathValue(r, "endpointToken", endpToken)
		rr := serve(handleUpdateEndpointConfig, r)
		assertStatus(t, rr, 400)
	})

	t.Run("update config invalid auth type", func(t *testing.T) {
		r := postJSON(t, "/", map[string]string{"auth_type": "basic"})
		r.Method = "PUT"
		withBrowserEndpoint(r, endpoint)
		withPathValue(r, "username", "alice")
		withPathValue(r, "endpointToken", endpToken)
		rr := serve(handleUpdateEndpointConfig, r)
		assertStatus(t, rr, 400)
	})

	t.Run("update config auth missing key", func(t *testing.T) {
		r := postJSON(t, "/", map[string]string{"auth_type": "header"})
		r.Method = "PUT"
		withBrowserEndpoint(r, endpoint)
		withPathValue(r, "username", "alice")
		withPathValue(r, "endpointToken", endpToken)
		rr := serve(handleUpdateEndpointConfig, r)
		assertStatus(t, rr, 400)
	})

	t.Run("update config bad ttl", func(t *testing.T) {
		r := postJSON(t, "/", map[string]interface{}{
			"ttl": map[string]string{"value": "-1"},
		})
		r.Method = "PUT"
		withBrowserEndpoint(r, endpoint)
		withPathValue(r, "username", "alice")
		withPathValue(r, "endpointToken", endpToken)
		rr := serve(handleUpdateEndpointConfig, r)
		assertStatus(t, rr, 400)
	})

	t.Run("update config bad urgency", func(t *testing.T) {
		r := postJSON(t, "/", map[string]interface{}{
			"urgency": map[string]string{"value": "critical"},
		})
		r.Method = "PUT"
		withBrowserEndpoint(r, endpoint)
		withPathValue(r, "username", "alice")
		withPathValue(r, "endpointToken", endpToken)
		rr := serve(handleUpdateEndpointConfig, r)
		assertStatus(t, rr, 400)
	})

	t.Run("update config topic too long", func(t *testing.T) {
		r := postJSON(t, "/", map[string]interface{}{
			"topic": map[string]string{"value": strings.Repeat("x", 33)},
		})
		r.Method = "PUT"
		withBrowserEndpoint(r, endpoint)
		withPathValue(r, "username", "alice")
		withPathValue(r, "endpointToken", endpToken)
		rr := serve(handleUpdateEndpointConfig, r)
		assertStatus(t, rr, 400)
	})

	t.Run("delete", func(t *testing.T) {
		r := httptest.NewRequest("DELETE", "/", nil)
		withBrowserEndpoint(r, endpoint)
		withPathValue(r, "username", "alice")
		withPathValue(r, "endpointToken", endpToken)
		rr := serve(handleDeleteEndpoint, r)
		assertStatus(t, rr, 204)

		// List should be empty
		r2 := httptest.NewRequest("GET", "/", nil)
		withBrowserEndpoint(r2, endpoint)
		withPathValue(r2, "username", "alice")
		rr2 := serve(handleListEndpoints, r2)
		var eps []endpointInfo
		decodeJSON(t, rr2, &eps)
		if len(eps) != 0 {
			t.Errorf("expected empty list after delete, got %d", len(eps))
		}
	})

	t.Run("delete not found", func(t *testing.T) {
		r := httptest.NewRequest("DELETE", "/", nil)
		withBrowserEndpoint(r, endpoint)
		withPathValue(r, "username", "alice")
		withPathValue(r, "endpointToken", "nonexistent")
		rr := serve(handleDeleteEndpoint, r)
		assertStatus(t, rr, 404)
	})
}

// ---- handleSend ----

func TestHandleSend_UsesPerProfileVAPIDKey(t *testing.T) {
	defer setupTestDB(t)()

	// Register via the real two-step flow so alice gets per-profile VAPID keys.
	r1 := postJSON(t, "/api/register", map[string]string{"username": "alice"})
	rr1 := serve(handleRegister, r1)
	assertStatus(t, rr1, 201)
	var claimResp map[string]string
	decodeJSON(t, rr1, &claimResp)

	r2 := postJSON(t, "/", map[string]interface{}{
		"subscription": map[string]string{"endpoint": "https://push.test/alice/ep1"},
		"setupToken":   claimResp["setupToken"],
	})
	withPathValue(r2, "username", "alice")
	assertStatus(t, serve(handleCompleteSetup, r2), 200)

	// Look up the subToken via the endpoint index.
	var subToken string
	db.View(func(tx *bolt.Tx) error {
		tok := tx.Bucket(bucketEndpIdx).Get([]byte("https://push.test/alice/ep1"))
		subToken = string(tok)
		return nil
	})

	endpToken := fixtureEndpoint(t, "alice", subToken)

	mock, restore := installMockSend(t, 201)
	defer restore()

	r := postJSON(t, "/api/send/"+endpToken, map[string]string{"msg": "hi"})
	withPathValue(r, "endpointToken", endpToken)
	assertStatus(t, serve(handleSend, r), 200)

	mock.mu.Lock()
	calls := mock.calls
	mock.mu.Unlock()
	if len(calls) != 1 {
		t.Fatalf("expected 1 send call, got %d", len(calls))
	}
	if calls[0].Opts.VAPIDPublicKey != claimResp["publicKey"] {
		t.Errorf("send used VAPID key %q, want profile key %q", calls[0].Opts.VAPIDPublicKey, claimResp["publicKey"])
	}
	if calls[0].Opts.VAPIDPublicKey == vapidPub {
		t.Error("send should not use global VAPID key for a profile with per-profile keys")
	}
}

func TestHandleSend_FallsBackToGlobalVAPIDKeyForLegacyProfile(t *testing.T) {
	defer setupTestDB(t)()

	// fixtureRegistered creates a profile without per-profile VAPID keys.
	subToken, _ := fixtureRegistered(t, "alice")
	endpToken := fixtureEndpoint(t, "alice", subToken)

	mock, restore := installMockSend(t, 201)
	defer restore()

	r := postJSON(t, "/api/send/"+endpToken, map[string]string{"msg": "hi"})
	withPathValue(r, "endpointToken", endpToken)
	assertStatus(t, serve(handleSend, r), 200)

	mock.mu.Lock()
	calls := mock.calls
	mock.mu.Unlock()
	if len(calls) != 1 {
		t.Fatalf("expected 1 send call, got %d", len(calls))
	}
	if calls[0].Opts.VAPIDPublicKey != vapidPub {
		t.Errorf("legacy profile should use global VAPID key, got %q", calls[0].Opts.VAPIDPublicKey)
	}
}

func TestHandleSend_JSON_Success(t *testing.T) {
	defer setupTestDB(t)()
	subToken, _ := fixtureRegistered(t, "alice")
	endpToken := fixtureEndpoint(t, "alice", subToken)

	mock, restore := installMockSend(t, 201)
	defer restore()

	r := postJSON(t, "/api/send/"+endpToken, map[string]string{"msg": "hello"})
	withPathValue(r, "endpointToken", endpToken)
	rr := serve(handleSend, r)
	assertStatus(t, rr, 200)

	var result map[string]int
	decodeJSON(t, rr, &result)
	if result["sent"] != 1 || result["failed"] != 0 {
		t.Errorf("result = %v, want {sent:1, failed:0}", result)
	}

	mock.mu.Lock()
	calls := mock.calls
	mock.mu.Unlock()
	if len(calls) != 1 {
		t.Fatalf("expected 1 send call, got %d", len(calls))
	}
	var payload map[string]interface{}
	json.Unmarshal(calls[0].Payload, &payload)
	if payload["body"] != "hello" {
		t.Errorf("payload body = %v, want hello", payload["body"])
	}
}

func TestHandleSend_ImageUsesEndpointOverride(t *testing.T) {
	defer setupTestDB(t)()
	subToken, _ := fixtureRegistered(t, "alice")
	const icon = "https://example.com/thumbnail.jpg"
	const image = "https://example.com/full.jpg"
	const preset = "https://example.com/preset.jpg"

	for _, tc := range []struct {
		name  string
		image FieldConfig
		want  string
	}{
		{name: "existing endpoint", want: ""},
		{name: "caller image", image: FieldConfig{Override: true}, want: image},
		{name: "fixed image", image: FieldConfig{Value: preset}, want: preset},
	} {
		t.Run(tc.name, func(t *testing.T) {
			token := fixtureEndpoint(t, "alice", subToken)
			if err := db.Update(func(tx *bolt.Tx) error {
				b := tx.Bucket(bucketSendEndps)
				var endpoint sendEndpRecord
				if err := json.Unmarshal(b.Get([]byte(token)), &endpoint); err != nil {
					return err
				}
				endpoint.Config.Icon = FieldConfig{Override: true}
				endpoint.Config.Image = tc.image
				data, err := json.Marshal(endpoint)
				if err != nil {
					return err
				}
				return b.Put([]byte(token), data)
			}); err != nil {
				t.Fatal(err)
			}

			mock, restore := installMockSend(t, 201)
			defer restore()
			r := postJSON(t, "/api/send/"+token, map[string]string{
				"msg": "Aircraft detected", "icon": icon, "image": image,
			})
			withPathValue(r, "endpointToken", token)
			assertStatus(t, serve(handleSend, r), 200)

			if len(mock.calls) != 1 {
				t.Fatalf("got %d notifications, want 1", len(mock.calls))
			}
			var message map[string]string
			if err := json.Unmarshal(mock.calls[0].Payload, &message); err != nil {
				t.Fatal(err)
			}
			if message["image"] != tc.want || message["icon"] != icon {
				t.Errorf("image = %q, icon = %q, want %q and %q", message["image"], message["icon"], tc.want, icon)
			}
		})
	}
}

func TestHandleSend_Form_Success(t *testing.T) {
	defer setupTestDB(t)()
	subToken, _ := fixtureRegistered(t, "alice")

	// Create endpoint with form format
	tok, _ := generateToken()
	ep := sendEndpRecord{
		Name:          "Test",
		Username:      "alice",
		BrowserTokens: []string{subToken},
		CreatedAt:     time.Now(),
		Config:        EndpointConfig{Msg: FieldConfig{Override: true}, RequestFormat: RequestFormatForm},
	}
	epData, _ := json.Marshal(ep)
	db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketSendEndps).Put([]byte(tok), epData)
	})

	_, restore := installMockSend(t, 201)
	defer restore()

	r := httptest.NewRequest("POST", "/api/send/"+tok, strings.NewReader("msg=hello"))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	withPathValue(r, "endpointToken", tok)
	rr := serve(handleSend, r)
	assertStatus(t, rr, 200)

	var result map[string]int
	decodeJSON(t, rr, &result)
	if result["sent"] != 1 {
		t.Errorf("sent = %d, want 1", result["sent"])
	}
}

func TestHandleSend_Headers_Success(t *testing.T) {
	defer setupTestDB(t)()
	subToken, _ := fixtureRegistered(t, "alice")

	tok, _ := generateToken()
	ep := sendEndpRecord{
		Name:          "Test",
		Username:      "alice",
		BrowserTokens: []string{subToken},
		CreatedAt:     time.Now(),
		Config:        EndpointConfig{Msg: FieldConfig{Override: true}, RequestFormat: RequestFormatHeaders},
	}
	epData, _ := json.Marshal(ep)
	db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketSendEndps).Put([]byte(tok), epData)
	})

	_, restore := installMockSend(t, 201)
	defer restore()

	r := httptest.NewRequest("POST", "/api/send/"+tok, nil)
	r.Header.Set("X-Msg", "hello")
	withPathValue(r, "endpointToken", tok)
	rr := serve(handleSend, r)
	assertStatus(t, rr, 200)

	var result map[string]int
	decodeJSON(t, rr, &result)
	if result["sent"] != 1 {
		t.Errorf("sent = %d, want 1", result["sent"])
	}
}

func TestHandleSend_FixedPreset_CallerIgnored(t *testing.T) {
	defer setupTestDB(t)()
	subToken, _ := fixtureRegistered(t, "alice")

	tok, _ := generateToken()
	ep := sendEndpRecord{
		Username:      "alice",
		BrowserTokens: []string{subToken},
		CreatedAt:     time.Now(),
		Config:        EndpointConfig{Msg: FieldConfig{Value: "fixed", Override: false}},
	}
	epData, _ := json.Marshal(ep)
	db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketSendEndps).Put([]byte(tok), epData)
	})

	mock, restore := installMockSend(t, 201)
	defer restore()

	r := postJSON(t, "/", map[string]string{"msg": "caller-value"})
	withPathValue(r, "endpointToken", tok)
	serve(handleSend, r)

	mock.mu.Lock()
	calls := mock.calls
	mock.mu.Unlock()
	if len(calls) != 1 {
		t.Fatalf("expected 1 send call")
	}
	var payload map[string]interface{}
	json.Unmarshal(calls[0].Payload, &payload)
	if payload["body"] != "fixed" {
		t.Errorf("body = %v, want 'fixed' (caller should be blocked)", payload["body"])
	}
}

func TestHandleSend_OverrideWithFallback(t *testing.T) {
	defer setupTestDB(t)()
	subToken, _ := fixtureRegistered(t, "alice")
	endpToken := fixtureEndpoint(t, "alice", subToken)

	mock, restore := installMockSend(t, 201)
	defer restore()

	// POST with no msg — should fall back to "Hello World" preset
	r := postJSON(t, "/", map[string]string{})
	withPathValue(r, "endpointToken", endpToken)
	serve(handleSend, r)

	mock.mu.Lock()
	calls := mock.calls
	mock.mu.Unlock()
	if len(calls) != 1 {
		t.Fatalf("expected 1 send call")
	}
	var payload map[string]interface{}
	json.Unmarshal(calls[0].Payload, &payload)
	if payload["body"] != "Hello World" {
		t.Errorf("body = %v, want 'Hello World' (fallback to preset)", payload["body"])
	}
}

func TestHandleSend_AuthHeader_Success(t *testing.T) {
	defer setupTestDB(t)()
	subToken, _ := fixtureRegistered(t, "alice")

	tok, _ := generateToken()
	ep := sendEndpRecord{
		Username:      "alice",
		BrowserTokens: []string{subToken},
		CreatedAt:     time.Now(),
		Config: EndpointConfig{
			Msg:      FieldConfig{Override: true},
			AuthType: AuthTypeHeader,
			AuthKey:  "X-Secret",
			AuthValue: "abc123",
		},
	}
	epData, _ := json.Marshal(ep)
	db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketSendEndps).Put([]byte(tok), epData)
	})

	_, restore := installMockSend(t, 201)
	defer restore()

	r := postJSON(t, "/", map[string]string{"msg": "hi"})
	r.Header.Set("X-Secret", "abc123")
	withPathValue(r, "endpointToken", tok)
	rr := serve(handleSend, r)
	assertStatus(t, rr, 200)
}

func TestHandleSend_AuthHeader_Fail(t *testing.T) {
	defer setupTestDB(t)()
	subToken, _ := fixtureRegistered(t, "alice")

	tok, _ := generateToken()
	ep := sendEndpRecord{
		Username:      "alice",
		BrowserTokens: []string{subToken},
		CreatedAt:     time.Now(),
		Config: EndpointConfig{
			AuthType:  AuthTypeHeader,
			AuthKey:   "X-Secret",
			AuthValue: "abc123",
		},
	}
	epData, _ := json.Marshal(ep)
	db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketSendEndps).Put([]byte(tok), epData)
	})

	r := postJSON(t, "/", map[string]string{})
	withPathValue(r, "endpointToken", tok)
	rr := serve(handleSend, r)
	assertStatus(t, rr, 401)
}

func TestHandleSend_AuthQuery_Success(t *testing.T) {
	defer setupTestDB(t)()
	subToken, _ := fixtureRegistered(t, "alice")

	tok, _ := generateToken()
	ep := sendEndpRecord{
		Username:      "alice",
		BrowserTokens: []string{subToken},
		CreatedAt:     time.Now(),
		Config: EndpointConfig{
			Msg:       FieldConfig{Override: true},
			AuthType:  AuthTypeQueryParam,
			AuthKey:   "token",
			AuthValue: "secret",
		},
	}
	epData, _ := json.Marshal(ep)
	db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketSendEndps).Put([]byte(tok), epData)
	})

	_, restore := installMockSend(t, 201)
	defer restore()

	r := postJSON(t, "/api/send/"+tok+"?token=secret", map[string]string{"msg": "hi"})
	withPathValue(r, "endpointToken", tok)
	rr := serve(handleSend, r)
	assertStatus(t, rr, 200)
}

func TestHandleSend_GoneSubscription_MarkedAndSkipped(t *testing.T) {
	defer setupTestDB(t)()
	subToken, _ := fixtureRegistered(t, "alice")
	endpToken := fixtureEndpoint(t, "alice", subToken)

	_, restore := installMockSend(t, 410)
	defer restore()

	// First send: push service returns 410 — should mark the sub as gone
	r := postJSON(t, "/", map[string]string{"msg": "hi"})
	withPathValue(r, "endpointToken", endpToken)
	rr := serve(handleSend, r)
	assertStatus(t, rr, 200)

	var result map[string]int
	decodeJSON(t, rr, &result)
	if result["failed"] != 1 || result["sent"] != 0 {
		t.Errorf("first send result = %v, want {sent:0, failed:1}", result)
	}

	// Sub should still exist in DB but LastPushStatus=410
	db.View(func(tx *bolt.Tx) error {
		data := tx.Bucket(bucketSubs).Get([]byte(subToken))
		if data == nil {
			t.Error("sub should still exist (cleanup is deferred to pruneBrowsers)")
			return nil
		}
		var sub subRecord
		json.Unmarshal(data, &sub)
		if sub.LastPushStatus != 410 {
			t.Errorf("LastPushStatus = %d, want 410", sub.LastPushStatus)
		}
		return nil
	})

	// Second send: the 410-marked sub should be skipped (no new push call)
	r2 := postJSON(t, "/", map[string]string{"msg": "hi again"})
	withPathValue(r2, "endpointToken", endpToken)
	rr2 := serve(handleSend, r2)
	assertStatus(t, rr2, 200)

	var result2 map[string]int
	decodeJSON(t, rr2, &result2)
	if result2["failed"] != 1 || result2["sent"] != 0 {
		t.Errorf("second send result = %v, want {sent:0, failed:1}", result2)
	}
}

func TestHandleSend_MultipleBrowsers(t *testing.T) {
	defer setupTestDB(t)()
	subToken1, _ := fixtureRegistered(t, "alice")
	subToken2, _ := fixtureRegistered(t, "alice2") // borrow the sub token

	// Create endpoint targeting both browsers (regardless of alice2 username)
	tok, _ := generateToken()
	ep := sendEndpRecord{
		Username:      "alice",
		BrowserTokens: []string{subToken1, subToken2},
		CreatedAt:     time.Now(),
		Config:        EndpointConfig{Msg: FieldConfig{Override: true}},
	}
	epData, _ := json.Marshal(ep)
	db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketSendEndps).Put([]byte(tok), epData)
	})

	mock, restore := installMockSend(t, 201)
	defer restore()

	r := postJSON(t, "/", map[string]string{"msg": "broadcast"})
	withPathValue(r, "endpointToken", tok)
	rr := serve(handleSend, r)
	assertStatus(t, rr, 200)

	var result map[string]int
	decodeJSON(t, rr, &result)
	if result["sent"] != 2 {
		t.Errorf("sent = %d, want 2", result["sent"])
	}

	mock.mu.Lock()
	callCount := len(mock.calls)
	mock.mu.Unlock()
	if callCount != 2 {
		t.Errorf("expected 2 send calls, got %d", callCount)
	}
}

func TestHandleSend_TitleFallsBackToLabel(t *testing.T) {
	defer setupTestDB(t)()
	subToken, _ := fixtureRegistered(t, "alice")
	endpToken := fixtureEndpoint(t, "alice", subToken)

	mock, restore := installMockSend(t, 201)
	defer restore()

	r := postJSON(t, "/", map[string]string{"msg": "hi"})
	withPathValue(r, "endpointToken", endpToken)
	serve(handleSend, r)

	mock.mu.Lock()
	calls := mock.calls
	mock.mu.Unlock()
	if len(calls) != 1 {
		t.Fatalf("expected 1 send call")
	}
	var payload map[string]interface{}
	json.Unmarshal(calls[0].Payload, &payload)
	if payload["title"] != "Test Endpoint" {
		t.Errorf("title = %v, want 'Test Endpoint' (endpoint name fallback)", payload["title"])
	}
}

func TestHandleSend_EndpointNotFound(t *testing.T) {
	defer setupTestDB(t)()

	r := postJSON(t, "/", map[string]string{"msg": "hi"})
	withPathValue(r, "endpointToken", "nonexistent")
	rr := serve(handleSend, r)
	assertStatus(t, rr, 404)
}

func TestHandleSend_BodyAlias(t *testing.T) {
	defer setupTestDB(t)()
	subToken, _ := fixtureRegistered(t, "alice")
	endpToken := fixtureEndpoint(t, "alice", subToken)

	mock, restore := installMockSend(t, 201)
	defer restore()

	r := postJSON(t, "/", map[string]string{"body": "via-alias"})
	withPathValue(r, "endpointToken", endpToken)
	serve(handleSend, r)

	mock.mu.Lock()
	calls := mock.calls
	mock.mu.Unlock()
	if len(calls) != 1 {
		t.Fatalf("expected 1 send call")
	}
	var payload map[string]interface{}
	json.Unmarshal(calls[0].Payload, &payload)
	if payload["body"] != "via-alias" {
		t.Errorf("body = %v, want 'via-alias'", payload["body"])
	}
}

// ---- handleProfilePage ----

func TestHandleProfilePage_ExistingUser(t *testing.T) {
	defer setupTestDB(t)()
	mustInitTemplates(t)
	fixtureRegistered(t, "alice")

	r := httptest.NewRequest("GET", "/alice", nil)
	withPathValue(r, "username", "alice")
	rr := serve(handleProfilePage, r)
	assertStatus(t, rr, 200)

	body := rr.Body.String()
	if !strings.Contains(body, "alice") {
		t.Error("profile page should contain the username")
	}
}

func TestHandleProfilePage_NonexistentUser(t *testing.T) {
	defer setupTestDB(t)()
	mustInitTemplates(t)

	r := httptest.NewRequest("GET", "/nobody", nil)
	withPathValue(r, "username", "nobody")
	rr := serve(handleProfilePage, r)
	assertStatus(t, rr, 404)
}

// ---- handleVapidKey ----

func TestHandleVapidKey(t *testing.T) {
	defer setupTestDB(t)()

	r := httptest.NewRequest("GET", "/api/vapid-public-key", nil)
	rr := serve(handleVapidKey, r)
	assertStatus(t, rr, 200)

	var resp map[string]string
	decodeJSON(t, rr, &resp)
	if resp["publicKey"] == "" {
		t.Error("publicKey should be non-empty")
	}
}

// ---- Mux routing smoke test ----

// ---- handleGuestSubscribe / handleGuestUnsubscribe ----

func TestHandleGuestSubscribe_Success(t *testing.T) {
	defer setupTestDB(t)()
	ownerToken, ownerEndpoint := fixtureRegistered(t, "alice")

	guestEndpoint := "https://push.test/guest1"
	r := postJSON(t, "/api/profile/alice/subscribe", map[string]interface{}{
		"subscription": map[string]string{"endpoint": guestEndpoint},
	})
	withPathValue(r, "username", "alice")
	rr := serve(handleGuestSubscribe, r)
	assertStatus(t, rr, 201)

	// Guest browser must now appear in the owner's browser list
	req := httptest.NewRequest("GET", "/api/profile/alice/browsers", nil)
	withBrowserEndpoint(req, ownerEndpoint)
	withPathValue(req, "username", "alice")
	rr2 := serve(handleListBrowsers, req)
	assertStatus(t, rr2, 200)

	var browsers []browserInfo
	decodeJSON(t, rr2, &browsers)
	if len(browsers) != 2 {
		t.Fatalf("expected 2 browsers (owner + guest), got %d: %v", len(browsers), browsers)
	}

	var foundGuest bool
	for _, b := range browsers {
		if b.Token == ownerToken {
			if b.IsGuest {
				t.Error("owner browser marked as guest")
			}
		} else {
			foundGuest = true
			if !b.IsGuest {
				t.Error("guest browser not marked as guest")
			}
		}
	}
	if !foundGuest {
		t.Error("guest browser not found in list")
	}
}

func TestHandleGuestSubscribe_WithLabel(t *testing.T) {
	defer setupTestDB(t)()
	_, ownerEndpoint := fixtureRegistered(t, "alice")

	r := postJSON(t, "/api/profile/alice/subscribe", map[string]interface{}{
		"subscription": map[string]string{"endpoint": "https://push.test/guest2"},
		"label":        "Oliver's Phone",
	})
	withPathValue(r, "username", "alice")
	rr := serve(handleGuestSubscribe, r)
	assertStatus(t, rr, 201)

	req := httptest.NewRequest("GET", "/api/profile/alice/browsers", nil)
	withBrowserEndpoint(req, ownerEndpoint)
	withPathValue(req, "username", "alice")
	rr2 := serve(handleListBrowsers, req)
	assertStatus(t, rr2, 200)

	var browsers []browserInfo
	decodeJSON(t, rr2, &browsers)
	var guestLabel string
	for _, b := range browsers {
		if b.IsGuest {
			guestLabel = b.Label
		}
	}
	if guestLabel != "Oliver's Phone" {
		t.Errorf("guest label = %q, want %q", guestLabel, "Oliver's Phone")
	}
}

func TestHandleGuestSubscribe_ProfileNotFound(t *testing.T) {
	defer setupTestDB(t)()

	r := postJSON(t, "/api/profile/nobody/subscribe", map[string]interface{}{
		"subscription": map[string]string{"endpoint": "https://push.test/guest3"},
	})
	withPathValue(r, "username", "nobody")
	rr := serve(handleGuestSubscribe, r)
	assertStatus(t, rr, 404)
}

func TestHandleGuestSubscribe_DuplicateEndpoint(t *testing.T) {
	defer setupTestDB(t)()
	_, existingEndpoint := fixtureRegistered(t, "alice")

	r := postJSON(t, "/api/profile/alice/subscribe", map[string]interface{}{
		"subscription": map[string]string{"endpoint": existingEndpoint},
	})
	withPathValue(r, "username", "alice")
	rr := serve(handleGuestSubscribe, r)
	assertStatus(t, rr, 409)
}

func TestHandleGuestSubscribe_BlockedFromManagement(t *testing.T) {
	defer setupTestDB(t)()
	fixtureRegistered(t, "alice")

	guestEndpoint := "https://push.test/guest4"
	r := postJSON(t, "/api/profile/alice/subscribe", map[string]interface{}{
		"subscription": map[string]string{"endpoint": guestEndpoint},
	})
	withPathValue(r, "username", "alice")
	rr := serve(handleGuestSubscribe, r)
	assertStatus(t, rr, 201)

	// Guest calling list-browsers should be blocked
	req := httptest.NewRequest("GET", "/api/profile/alice/browsers", nil)
	withBrowserEndpoint(req, guestEndpoint)
	withPathValue(req, "username", "alice")
	rr2 := serve(handleListBrowsers, req)
	assertStatus(t, rr2, 403)
}

func TestHandleCheckBrowser_GuestReportsIsGuest(t *testing.T) {
	defer setupTestDB(t)()
	fixtureRegistered(t, "alice")

	guestEndpoint := "https://push.test/guest5"
	sub := postJSON(t, "/api/profile/alice/subscribe", map[string]interface{}{
		"subscription": map[string]string{"endpoint": guestEndpoint},
	})
	withPathValue(sub, "username", "alice")
	assertStatus(t, serve(handleGuestSubscribe, sub), 201)

	r := postJSON(t, "/api/check-browser", map[string]string{"endpoint": guestEndpoint})
	rr := serve(handleCheckBrowser, r)
	assertStatus(t, rr, 200)

	var resp map[string]interface{}
	decodeJSON(t, rr, &resp)
	if resp["registered"] != true {
		t.Errorf("registered = %v, want true", resp["registered"])
	}
	if resp["username"] != "alice" {
		t.Errorf("username = %v, want alice", resp["username"])
	}
	if resp["isGuest"] != true {
		t.Errorf("isGuest = %v, want true", resp["isGuest"])
	}
}

func TestHandleGuestUnsubscribe_Success(t *testing.T) {
	defer setupTestDB(t)()
	_, ownerEndpoint := fixtureRegistered(t, "alice")

	guestEndpoint := "https://push.test/guest6"
	sub := postJSON(t, "/api/profile/alice/subscribe", map[string]interface{}{
		"subscription": map[string]string{"endpoint": guestEndpoint},
	})
	withPathValue(sub, "username", "alice")
	assertStatus(t, serve(handleGuestSubscribe, sub), 201)

	// Unsubscribe
	del := httptest.NewRequest("DELETE", "/api/profile/alice/subscribe", nil)
	withBrowserEndpoint(del, guestEndpoint)
	withPathValue(del, "username", "alice")
	assertStatus(t, serve(handleGuestUnsubscribe, del), 204)

	// Guest should be gone from browser list
	req := httptest.NewRequest("GET", "/api/profile/alice/browsers", nil)
	withBrowserEndpoint(req, ownerEndpoint)
	withPathValue(req, "username", "alice")
	rr := serve(handleListBrowsers, req)
	assertStatus(t, rr, 200)

	var browsers []browserInfo
	decodeJSON(t, rr, &browsers)
	if len(browsers) != 1 {
		t.Errorf("expected 1 browser after unsubscribe, got %d", len(browsers))
	}
}

func TestHandleGuestUnsubscribe_OwnerBlocked(t *testing.T) {
	defer setupTestDB(t)()
	_, ownerEndpoint := fixtureRegistered(t, "alice")

	// Owner trying to use the guest unsubscribe endpoint should get 403
	del := httptest.NewRequest("DELETE", "/api/profile/alice/subscribe", nil)
	withBrowserEndpoint(del, ownerEndpoint)
	withPathValue(del, "username", "alice")
	assertStatus(t, serve(handleGuestUnsubscribe, del), 403)
}

func TestHandleDeleteBrowser_GuestNotCountedForProfileTeardown(t *testing.T) {
	defer setupTestDB(t)()
	ownerToken, ownerEndpoint := fixtureRegistered(t, "alice")

	// Add a guest
	sub := postJSON(t, "/api/profile/alice/subscribe", map[string]interface{}{
		"subscription": map[string]string{"endpoint": "https://push.test/guest7"},
	})
	withPathValue(sub, "username", "alice")
	assertStatus(t, serve(handleGuestSubscribe, sub), 201)

	// Delete the owner (last non-guest) browser
	del := httptest.NewRequest("DELETE", "/api/profile/alice/browsers/"+ownerToken, nil)
	withBrowserEndpoint(del, ownerEndpoint)
	withPathValue(del, "username", "alice")
	withPathValue(del, "subToken", ownerToken)
	assertStatus(t, serve(handleDeleteBrowser, del), 204)

	// Profile should be gone (home record deleted)
	db.View(func(tx *bolt.Tx) error {
		if tx.Bucket(bucketHomes).Get([]byte("alice")) != nil {
			t.Error("homes[alice] should be deleted when last owner browser removed")
		}
		// Guest sub should also be cleaned up
		count := 0
		tx.Bucket(bucketSubs).ForEach(func(_, v []byte) error {
			var s subRecord
			if json.Unmarshal(v, &s) == nil && s.Username == "alice" {
				count++
			}
			return nil
		})
		if count != 0 {
			t.Errorf("expected 0 subs after profile deletion, got %d", count)
		}
		return nil
	})
}

func TestMuxRouting(t *testing.T) {
	defer setupTestDB(t)()
	mustInitTemplates(t)

	srv := httptest.NewServer(newMux())
	defer srv.Close()

	get := func(path string) int {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	post := func(path string) int {
		resp, err := http.Post(srv.URL+path, "application/json", strings.NewReader("{}"))
		if err != nil {
			t.Fatalf("POST %s: %v", path, err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}

	if s := get("/"); s != 200 {
		t.Errorf("GET / = %d, want 200", s)
	}
	if s := get("/api/vapid-public-key"); s != 200 {
		t.Errorf("GET /api/vapid-public-key = %d, want 200", s)
	}
	// Route matched — returns 400 (missing endpoint), not 404
	if s := post("/api/check-browser"); s != 400 {
		t.Errorf("POST /api/check-browser = %d, want 400", s)
	}
	// Non-existent username returns 404 from handler
	if s := get("/nosuchuser"); s != 404 {
		t.Errorf("GET /nosuchuser = %d, want 404", s)
	}
}

// ---- handleGetSettings / handleUpdateSettings ----

func TestHandleSettings_GetAndUpdate(t *testing.T) {
	defer setupTestDB(t)()
	_, endpoint := fixtureRegistered(t, "alice")

	// Default: guest signups enabled
	r := httptest.NewRequest("GET", "/api/profile/alice/settings", nil)
	withBrowserEndpoint(r, endpoint)
	withPathValue(r, "username", "alice")
	rr := serve(handleGetSettings, r)
	assertStatus(t, rr, 200)

	var settings map[string]bool
	decodeJSON(t, rr, &settings)
	if !settings["guestSignupsEnabled"] {
		t.Error("expected guestSignupsEnabled=true by default")
	}

	// Disable guest signups
	r2 := postJSON(t, "/", map[string]bool{"guestSignupsEnabled": false})
	r2.Method = "PUT"
	withBrowserEndpoint(r2, endpoint)
	withPathValue(r2, "username", "alice")
	rr2 := serve(handleUpdateSettings, r2)
	assertStatus(t, rr2, 204)

	// Verify disabled
	r3 := httptest.NewRequest("GET", "/api/profile/alice/settings", nil)
	withBrowserEndpoint(r3, endpoint)
	withPathValue(r3, "username", "alice")
	rr3 := serve(handleGetSettings, r3)
	var settings2 map[string]bool
	decodeJSON(t, rr3, &settings2)
	if settings2["guestSignupsEnabled"] {
		t.Error("expected guestSignupsEnabled=false after update")
	}
}

func TestHandleGuestSubscribe_DisabledProfile(t *testing.T) {
	defer setupTestDB(t)()
	_, endpoint := fixtureRegistered(t, "alice")

	// Disable guest signups
	r := postJSON(t, "/", map[string]bool{"guestSignupsEnabled": false})
	r.Method = "PUT"
	withBrowserEndpoint(r, endpoint)
	withPathValue(r, "username", "alice")
	assertStatus(t, serve(handleUpdateSettings, r), 204)

	// Guest subscribe should be blocked
	r2 := postJSON(t, "/api/profile/alice/subscribe", map[string]interface{}{
		"subscription": map[string]string{"endpoint": "https://push.test/guest-blocked"},
	})
	withPathValue(r2, "username", "alice")
	rr := serve(handleGuestSubscribe, r2)
	assertStatus(t, rr, 403)
}

// ---- handlePruneBrowsers ----

func TestHandlePruneBrowsers(t *testing.T) {
	defer setupTestDB(t)()
	subToken, endpoint := fixtureRegistered(t, "alice")
	endpToken := fixtureEndpoint(t, "alice", subToken)

	// Mark the sub as gone (410)
	db.Update(func(tx *bolt.Tx) error {
		data := tx.Bucket(bucketSubs).Get([]byte(subToken))
		var sub subRecord
		json.Unmarshal(data, &sub)
		sub.LastPushStatus = 410
		updated, _ := json.Marshal(sub)
		return tx.Bucket(bucketSubs).Put([]byte(subToken), updated)
	})

	// Add a second healthy browser so the profile survives
	subToken2, endpoint2 := fixtureRegistered(t, "alice2")
	db.Update(func(tx *bolt.Tx) error {
		data := tx.Bucket(bucketSubs).Get([]byte(subToken2))
		var sub subRecord
		json.Unmarshal(data, &sub)
		sub.Username = "alice"
		updated, _ := json.Marshal(sub)
		return tx.Bucket(bucketSubs).Put([]byte(subToken2), updated)
	})

	r := httptest.NewRequest("DELETE", "/api/profile/alice/browsers", nil)
	withBrowserEndpoint(r, endpoint2)
	withPathValue(r, "username", "alice")
	rr := serve(handlePruneBrowsers, r)
	assertStatus(t, rr, 200)

	var result map[string]int
	decodeJSON(t, rr, &result)
	if result["pruned"] != 1 {
		t.Errorf("pruned = %d, want 1", result["pruned"])
	}

	db.View(func(tx *bolt.Tx) error {
		if tx.Bucket(bucketSubs).Get([]byte(subToken)) != nil {
			t.Error("dead sub should be deleted after prune")
		}
		if tx.Bucket(bucketEndpIdx).Get([]byte(endpoint)) != nil {
			t.Error("dead sub endpoint should be removed from index after prune")
		}
		data := tx.Bucket(bucketSendEndps).Get([]byte(endpToken))
		var ep sendEndpRecord
		json.Unmarshal(data, &ep)
		for _, bt := range ep.BrowserTokens {
			if bt == subToken {
				t.Error("dead sub token should be removed from endpoint BrowserTokens after prune")
			}
		}
		return nil
	})
}

func TestHandlePruneBrowsers_NoneToRemove(t *testing.T) {
	defer setupTestDB(t)()
	_, endpoint := fixtureRegistered(t, "alice")

	r := httptest.NewRequest("DELETE", "/api/profile/alice/browsers", nil)
	withBrowserEndpoint(r, endpoint)
	withPathValue(r, "username", "alice")
	rr := serve(handlePruneBrowsers, r)
	assertStatus(t, rr, 200)

	var result map[string]int
	decodeJSON(t, rr, &result)
	if result["pruned"] != 0 {
		t.Errorf("pruned = %d, want 0 when no dead browsers", result["pruned"])
	}
}

func TestHandlePruneBrowsers_LastOwnerBrowser_DeletesProfile(t *testing.T) {
	defer setupTestDB(t)()
	ownerToken, ownerEndpoint := fixtureRegistered(t, "alice")
	_ = fixtureEndpoint(t, "alice", ownerToken)

	// Add a guest browser that should survive pruning consideration (guests are
	// not counted as owner browsers), then also mark it dead so it gets pruned too.
	guestEndpoint := "https://push.test/guest-prune"
	sub := postJSON(t, "/api/profile/alice/subscribe", map[string]interface{}{
		"subscription": map[string]string{"endpoint": guestEndpoint},
	})
	withPathValue(sub, "username", "alice")
	assertStatus(t, serve(handleGuestSubscribe, sub), 201)

	// Mark owner browser as dead (410)
	db.Update(func(tx *bolt.Tx) error {
		data := tx.Bucket(bucketSubs).Get([]byte(ownerToken))
		var s subRecord
		json.Unmarshal(data, &s)
		s.LastPushStatus = 410
		updated, _ := json.Marshal(s)
		return tx.Bucket(bucketSubs).Put([]byte(ownerToken), updated)
	})

	// Prune — the guest endpoint is used to authenticate since it's still live.
	// (In practice the user would use the owner endpoint but the auth check only
	// requires the endpoint to belong to the profile, not to be non-guest.)
	r := httptest.NewRequest("DELETE", "/api/profile/alice/browsers", nil)
	withBrowserEndpoint(r, ownerEndpoint) // still in index at auth time
	withPathValue(r, "username", "alice")
	rr := serve(handlePruneBrowsers, r)
	assertStatus(t, rr, 200)

	var result map[string]int
	decodeJSON(t, rr, &result)
	if result["pruned"] != 1 {
		t.Errorf("pruned = %d, want 1", result["pruned"])
	}

	db.View(func(tx *bolt.Tx) error {
		if tx.Bucket(bucketHomes).Get([]byte("alice")) != nil {
			t.Error("alice's home record should be deleted when last owner browser is pruned")
		}
		// All subs (including the guest) should be cleaned up
		count := 0
		tx.Bucket(bucketSubs).ForEach(func(_, v []byte) error {
			var s subRecord
			if json.Unmarshal(v, &s) == nil && s.Username == "alice" {
				count++
			}
			return nil
		})
		if count != 0 {
			t.Errorf("expected 0 subs after profile deletion, got %d", count)
		}
		return nil
	})
}

// ---- handleAdminDeleteProfile ----

func TestHandleAdminDeleteProfile(t *testing.T) {
	defer setupTestDB(t)()
	adminPassword = "testpass"
	adminSlug = "admin-test"

	ownerToken, _ := fixtureRegistered(t, "alice")
	_ = fixtureEndpoint(t, "alice", ownerToken)

	// Add a guest browser
	guestSub := postJSON(t, "/api/profile/alice/subscribe", map[string]interface{}{
		"subscription": map[string]string{"endpoint": "https://push.test/guest-admin"},
	})
	withPathValue(guestSub, "username", "alice")
	assertStatus(t, serve(handleGuestSubscribe, guestSub), 201)

	r := httptest.NewRequest("POST", "/admin-test/delete-profile", strings.NewReader("username=alice"))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	r.AddCookie(&http.Cookie{Name: "admin_session", Value: adminCookieValue()})
	rr := serve(handleAdminDeleteProfile, r)
	if rr.Code != http.StatusSeeOther {
		t.Errorf("status = %d, want %d", rr.Code, http.StatusSeeOther)
	}

	db.View(func(tx *bolt.Tx) error {
		if tx.Bucket(bucketHomes).Get([]byte("alice")) != nil {
			t.Error("alice's home record should be deleted")
		}
		count := 0
		tx.Bucket(bucketSubs).ForEach(func(_, v []byte) error {
			var s subRecord
			if json.Unmarshal(v, &s) == nil && s.Username == "alice" {
				count++
			}
			return nil
		})
		if count != 0 {
			t.Errorf("expected 0 subs, got %d", count)
		}
		epCount := 0
		tx.Bucket(bucketSendEndps).ForEach(func(_, v []byte) error {
			var ep sendEndpRecord
			if json.Unmarshal(v, &ep) == nil && ep.Username == "alice" {
				epCount++
			}
			return nil
		})
		if epCount != 0 {
			t.Errorf("expected 0 endpoints, got %d", epCount)
		}
		return nil
	})
}

func TestHandleAdminDeleteProfile_NotAdmin(t *testing.T) {
	defer setupTestDB(t)()
	adminPassword = "testpass"
	adminSlug = "admin-test"

	r := httptest.NewRequest("POST", "/admin-test/delete-profile", strings.NewReader("username=alice"))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rr := serve(handleAdminDeleteProfile, r)
	assertStatus(t, rr, 403)
}

func TestHandleAdminDeleteProfile_NotFound(t *testing.T) {
	defer setupTestDB(t)()
	adminPassword = "testpass"
	adminSlug = "admin-test"

	r := httptest.NewRequest("POST", "/admin-test/delete-profile", strings.NewReader("username=nobody"))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	r.AddCookie(&http.Cookie{Name: "admin_session", Value: adminCookieValue()})
	rr := serve(handleAdminDeleteProfile, r)
	assertStatus(t, rr, 404)
}

// ---- validFormToken ----

func TestValidFormToken(t *testing.T) {
	t.Parallel()
	valid := []string{"a", "abc", "my-hook", "my_hook", strings.Repeat("a", 64), "ABC123"}
	for _, tok := range valid {
		if !validFormToken(tok) {
			t.Errorf("validFormToken(%q) = false, want true", tok)
		}
	}
	invalid := []string{"", strings.Repeat("a", 65), "my hook", "my.hook", "my/hook"}
	for _, tok := range invalid {
		if validFormToken(tok) {
			t.Errorf("validFormToken(%q) = true, want false", tok)
		}
	}
}

// ---- appendEvent / countRecentEvents ----

func TestEventHelpers(t *testing.T) {
	defer setupTestDB(t)()

	token := "testtok"
	now := time.Now()

	db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketEndpEvents)
		// Insert 3 events: 2 recent, 1 old
		appendEvent(b, token, now.Add(-30*time.Minute))
		appendEvent(b, token, now.Add(-10*time.Minute))
		appendEvent(b, token, now.Add(-90*time.Minute)) // older than 1h
		return nil
	})

	db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketEndpEvents)
		n := countRecentEvents(b, token, time.Hour)
		if n != 2 {
			t.Errorf("countRecentEvents(1h) = %d, want 2", n)
		}
		n2 := countRecentEvents(b, token, 2*time.Hour)
		if n2 != 3 {
			t.Errorf("countRecentEvents(2h) = %d, want 3", n2)
		}
		return nil
	})
}

// ---- Web form: enable / update / disable ----

func TestFormCRUD(t *testing.T) {
	defer setupTestDB(t)()
	mustInitTemplates(t)
	subToken, endpoint := fixtureRegistered(t, "alice")

	var formEndpToken, formToken string

	t.Run("create via API", func(t *testing.T) {
		r := httptest.NewRequest("POST", "/api/profile/alice/forms", nil)
		withBrowserEndpoint(r, endpoint)
		withPathValue(r, "username", "alice")
		rr := serve(handleCreateForm, r)
		assertStatus(t, rr, 201)

		var info endpointInfo
		decodeJSON(t, rr, &info)
		if info.Token == "" {
			t.Fatal("expected token in response")
		}
		if info.Name != "New Form" {
			t.Errorf("name = %q, want 'New Form'", info.Name)
		}
		if !info.FormOnly {
			t.Error("expected form_only=true")
		}
		if info.FormURL == "" {
			t.Error("expected form_url to be set on creation")
		}
		if info.URL != "" {
			t.Errorf("expected no webhook URL for form-only record, got %q", info.URL)
		}
		if len(info.BrowserTokens) != 1 || info.BrowserTokens[0] != subToken {
			t.Errorf("browser tokens = %v, want [%q]", info.BrowserTokens, subToken)
		}
		formEndpToken = info.Token
		parts := strings.Split(strings.TrimRight(info.FormURL, "/"), "/")
		formToken = parts[len(parts)-1]
	})

	t.Run("appears in list as form_only", func(t *testing.T) {
		r := httptest.NewRequest("GET", "/api/profile/alice/endpoints", nil)
		withBrowserEndpoint(r, endpoint)
		withPathValue(r, "username", "alice")
		rr := serve(handleListEndpoints, r)
		assertStatus(t, rr, 200)

		var eps []endpointInfo
		decodeJSON(t, rr, &eps)
		if len(eps) != 1 {
			t.Fatalf("expected 1 item, got %d", len(eps))
		}
		if !eps[0].FormOnly {
			t.Error("expected form_only=true in list")
		}
		if eps[0].URL != "" {
			t.Errorf("expected no webhook URL in list, got %q", eps[0].URL)
		}
	})

	t.Run("form page renders", func(t *testing.T) {
		r := httptest.NewRequest("GET", "/alice/"+formToken, nil)
		withPathValue(r, "username", "alice")
		withPathValue(r, "formToken", formToken)
		rr := serve(handleFormPage, r)
		assertStatus(t, rr, 200)
	})

	t.Run("get form config", func(t *testing.T) {
		r := httptest.NewRequest("GET", "/api/form/alice/"+formToken, nil)
		withPathValue(r, "username", "alice")
		withPathValue(r, "formToken", formToken)
		rr := serve(handleGetFormConfig, r)
		assertStatus(t, rr, 200)
		var cfg map[string]interface{}
		decodeJSON(t, rr, &cfg)
		if cfg["name"] == nil {
			t.Error("expected name in form config")
		}
	})

	t.Run("update form slug", func(t *testing.T) {
		r := postJSON(t, "/", map[string]string{"token": "my-form"})
		r.Method = "PATCH"
		withBrowserEndpoint(r, endpoint)
		withPathValue(r, "username", "alice")
		withPathValue(r, "endpointToken", formEndpToken)
		rr := serve(handleUpdateFormToken, r)
		assertStatus(t, rr, 200)

		var updateResp map[string]string
		decodeJSON(t, rr, &updateResp)
		if !strings.HasSuffix(updateResp["form_url"], "/my-form") {
			t.Errorf("form_url = %q, expected to end with /my-form", updateResp["form_url"])
		}
	})

	t.Run("old slug 404 after rename", func(t *testing.T) {
		r := httptest.NewRequest("GET", "/alice/"+formToken, nil)
		withPathValue(r, "username", "alice")
		withPathValue(r, "formToken", formToken)
		rr := serve(handleFormPage, r)
		assertStatus(t, rr, 404)
	})

	t.Run("delete form record removes page", func(t *testing.T) {
		r := httptest.NewRequest("DELETE", "/", nil)
		withBrowserEndpoint(r, endpoint)
		withPathValue(r, "username", "alice")
		withPathValue(r, "endpointToken", formEndpToken)
		assertStatus(t, serve(handleDeleteEndpoint, r), 204)

		r2 := httptest.NewRequest("GET", "/alice/my-form", nil)
		withPathValue(r2, "username", "alice")
		withPathValue(r2, "formToken", "my-form")
		assertStatus(t, serve(handleFormPage, r2), 404)
	})
}

func TestHandleFormPage_NotFound(t *testing.T) {
	defer setupTestDB(t)()
	mustInitTemplates(t)
	fixtureRegistered(t, "alice")

	r := httptest.NewRequest("GET", "/alice/nosuchform", nil)
	withPathValue(r, "username", "alice")
	withPathValue(r, "formToken", "nosuchform")
	rr := serve(handleFormPage, r)
	assertStatus(t, rr, 404)
}

func TestHandleUpdateFormToken_InvalidSlug(t *testing.T) {
	defer setupTestDB(t)()
	subToken, endpoint := fixtureRegistered(t, "alice")
	endpToken, _ := fixtureForm(t, "alice", subToken)

	r := postJSON(t, "/", map[string]string{"token": "has spaces"})
	r.Method = "PATCH"
	withBrowserEndpoint(r, endpoint)
	withPathValue(r, "username", "alice")
	withPathValue(r, "endpointToken", endpToken)
	rr := serve(handleUpdateFormToken, r)
	assertStatus(t, rr, 400)
}

// ---- handleFormSend ----

func TestHandleFormSend_Success(t *testing.T) {
	defer setupTestDB(t)()
	subToken, _ := fixtureRegistered(t, "alice")
	endpToken, formToken := fixtureForm(t, "alice", subToken)

	mock, restore := installMockSend(t, 201)
	defer restore()

	r := postJSON(t, "/api/form/alice/"+formToken+"/send", map[string]string{"msg": "form-hello"})
	withPathValue(r, "username", "alice")
	withPathValue(r, "formToken", formToken)
	rr2 := serve(handleFormSend, r)
	assertStatus(t, rr2, 200)

	var result struct {
		Sent     int   `json:"sent"`
		Failed   int   `json:"failed"`
		Statuses []int `json:"statuses"`
	}
	decodeJSON(t, rr2, &result)
	if result.Sent != 1 {
		t.Errorf("sent = %d, want 1", result.Sent)
	}

	mock.mu.Lock()
	calls := mock.calls
	mock.mu.Unlock()
	if len(calls) != 1 {
		t.Fatalf("expected 1 send call, got %d", len(calls))
	}

	// Verify FormCount incremented
	db.View(func(tx *bolt.Tx) error {
		data := tx.Bucket(bucketSendEndps).Get([]byte(endpToken))
		var ep sendEndpRecord
		json.Unmarshal(data, &ep)
		if ep.FormCount != 1 {
			t.Errorf("FormCount = %d, want 1", ep.FormCount)
		}
		return nil
	})
}

func TestHandleFormSend_NotFound(t *testing.T) {
	defer setupTestDB(t)()
	fixtureRegistered(t, "alice")

	r := postJSON(t, "/", map[string]string{"msg": "hi"})
	withPathValue(r, "username", "alice")
	withPathValue(r, "formToken", "nonexistent")
	rr := serve(handleFormSend, r)
	assertStatus(t, rr, 404)
}

// ---- Counter increments ----

func TestHandleSend_IncrementsCounters(t *testing.T) {
	defer setupTestDB(t)()
	subToken, _ := fixtureRegistered(t, "alice")
	endpToken := fixtureEndpoint(t, "alice", subToken)

	_, restore := installMockSend(t, 201)
	defer restore()

	// Send twice
	for i := 0; i < 2; i++ {
		r := postJSON(t, "/", map[string]string{"msg": "hi"})
		withPathValue(r, "endpointToken", endpToken)
		assertStatus(t, serve(handleSend, r), 200)
	}

	db.View(func(tx *bolt.Tx) error {
		// Endpoint send count
		data := tx.Bucket(bucketSendEndps).Get([]byte(endpToken))
		var ep sendEndpRecord
		json.Unmarshal(data, &ep)
		if ep.SendCount != 2 {
			t.Errorf("SendCount = %d, want 2", ep.SendCount)
		}

		// Browser push count
		subData := tx.Bucket(bucketSubs).Get([]byte(subToken))
		var sub subRecord
		json.Unmarshal(subData, &sub)
		if sub.PushCount != 2 {
			t.Errorf("PushCount = %d, want 2", sub.PushCount)
		}
		if sub.LastPushAt == nil {
			t.Error("LastPushAt should be set after successful push")
		}
		if sub.LastPushStatus != 201 {
			t.Errorf("LastPushStatus = %d, want 201", sub.LastPushStatus)
		}
		return nil
	})

	// ListBrowsers should report PushCountHour >= 2
	_, endpoint := fixtureRegistered(t, "alice2")
	// Re-use alice's fixture to check hour count via list — but we need alice's endpoint
	// Instead check directly via countRecentEvents
	db.View(func(tx *bolt.Tx) error {
		n := countRecentEvents(tx.Bucket(bucketBrowserEvents), subToken, time.Hour)
		if n != 2 {
			t.Errorf("browser event count (1h) = %d, want 2", n)
		}
		n2 := countRecentEvents(tx.Bucket(bucketEndpEvents), endpToken, time.Hour)
		if n2 != 2 {
			t.Errorf("endpoint event count (1h) = %d, want 2", n2)
		}
		return nil
	})
	_ = endpoint
}

// ===== Rate limiting =====

// testRemoteIP is the default remote address set by httptest.NewRequest.
const testRemoteIP = "192.0.2.1"

// exhaustRL pre-fills the rate limiter so the next request from testRemoteIP is blocked.
func exhaustRL(key string, limits []rateLimit) {
	for _, l := range limits {
		// Fill whichever sub-limit has the smallest count first.
		_ = l
	}
	// Drive allow() until it starts returning false to find the binding limit,
	// then top it up. Simpler: just call allow() max-count times for the
	// tightest limit; that blocks all windows simultaneously.
	min := limits[0].count
	for _, l := range limits[1:] {
		if l.count < min {
			min = l.count
		}
	}
	for i := 0; i < min; i++ {
		globalRL.allow(key, limits)
	}
}

func TestRateLimit_Register(t *testing.T) {
	defer setupTestDB(t)()
	exhaustRL("register:"+testRemoteIP, limitsRegistration)

	r := postJSON(t, "/api/register", map[string]interface{}{
		"username":     "alice",
		"subscription": map[string]string{"endpoint": "https://push.test/ep1"},
	})
	assertStatus(t, serve(handleRegister, r), 429)
}

func TestRateLimit_Join(t *testing.T) {
	defer setupTestDB(t)()
	_, ownerEndpoint := fixtureRegistered(t, "alice")

	// Generate a link code before exhausting the rate limit
	codeR := postJSON(t, "/api/profile/alice/link-code", nil)
	withBrowserEndpoint(codeR, ownerEndpoint)
	withPathValue(codeR, "username", "alice")
	codeRR := serve(handleLinkCode, codeR)
	assertStatus(t, codeRR, 200)
	var codeResp map[string]interface{}
	decodeJSON(t, codeRR, &codeResp)
	code := codeResp["code"].(string)

	exhaustRL("register:"+testRemoteIP, limitsRegistration)

	r := postJSON(t, "/api/join", map[string]interface{}{
		"code":         code,
		"subscription": map[string]string{"endpoint": "https://push.test/new"},
	})
	assertStatus(t, serve(handleJoin, r), 429)
}

func TestRateLimit_GuestSubscribe(t *testing.T) {
	defer setupTestDB(t)()
	fixtureRegistered(t, "alice")
	exhaustRL("register:"+testRemoteIP, limitsRegistration)

	r := postJSON(t, "/api/profile/alice/subscribe", map[string]interface{}{
		"subscription": map[string]string{"endpoint": "https://push.test/guest"},
	})
	withPathValue(r, "username", "alice")
	assertStatus(t, serve(handleGuestSubscribe, r), 429)
}

func TestRateLimit_Send(t *testing.T) {
	defer setupTestDB(t)()
	subToken, _ := fixtureRegistered(t, "alice")
	endpToken := fixtureEndpoint(t, "alice", subToken)
	exhaustRL("send:"+endpToken, limitsSend)

	r := postJSON(t, "/api/send/"+endpToken, map[string]string{"msg": "hi"})
	withPathValue(r, "endpointToken", endpToken)
	assertStatus(t, serve(handleSend, r), 429)
}

func TestRateLimit_FormSend(t *testing.T) {
	defer setupTestDB(t)()
	subToken, _ := fixtureRegistered(t, "alice")
	_, formToken := fixtureForm(t, "alice", subToken)

	exhaustRL("form:"+testRemoteIP, limitsFormSend)

	r := postJSON(t, "/api/form/alice/"+formToken+"/send", map[string]string{"msg": "hi"})
	withPathValue(r, "username", "alice")
	withPathValue(r, "formToken", formToken)
	assertStatus(t, serve(handleFormSend, r), 429)
}

// ===== Resource caps =====

// addBrowsersToProfile inserts n browsers directly into the DB for the given username.
func addBrowsersToProfile(t *testing.T, username string, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		tok, err := generateToken()
		if err != nil {
			t.Fatalf("generateToken: %v", err)
		}
		ep := fmt.Sprintf("https://push.test/cap-%s-%d", username, i)
		if err := db.Update(func(tx *bolt.Tx) error {
			subData, _ := json.Marshal(subRecord{
				Sub:       webpush.Subscription{Endpoint: ep},
				Username:  username,
				Label:     "Cap Test Browser",
				CreatedAt: time.Now(),
			})
			if err := tx.Bucket(bucketSubs).Put([]byte(tok), subData); err != nil {
				return err
			}
			return tx.Bucket(bucketEndpIdx).Put([]byte(ep), []byte(tok))
		}); err != nil {
			t.Fatalf("addBrowsersToProfile: %v", err)
		}
	}
}

func TestBrowserCap_GuestSubscribe(t *testing.T) {
	defer setupTestDB(t)()
	fixtureRegistered(t, "alice") // 1 browser
	addBrowsersToProfile(t, "alice", maxBrowsersPerProfile-1) // fill to cap

	r := postJSON(t, "/api/profile/alice/subscribe", map[string]interface{}{
		"subscription": map[string]string{"endpoint": "https://push.test/cap-over-limit"},
	})
	withPathValue(r, "username", "alice")
	rr := serve(handleGuestSubscribe, r)
	assertStatus(t, rr, 409)
	if !strings.Contains(rr.Body.String(), "browser limit") {
		t.Errorf("expected 'browser limit' in body, got: %s", rr.Body.String())
	}
}

func TestBrowserCap_Join(t *testing.T) {
	defer setupTestDB(t)()
	_, ownerEndpoint := fixtureRegistered(t, "alice") // 1 browser
	addBrowsersToProfile(t, "alice", maxBrowsersPerProfile-1) // fill to cap

	// Generate link code
	codeR := postJSON(t, "/api/profile/alice/link-code", nil)
	withBrowserEndpoint(codeR, ownerEndpoint)
	withPathValue(codeR, "username", "alice")
	codeRR := serve(handleLinkCode, codeR)
	assertStatus(t, codeRR, 200)
	var codeResp map[string]interface{}
	decodeJSON(t, codeRR, &codeResp)
	code := codeResp["code"].(string)

	r := postJSON(t, "/api/join", map[string]interface{}{
		"code":         code,
		"subscription": map[string]string{"endpoint": "https://push.test/cap-join-over"},
	})
	rr := serve(handleJoin, r)
	assertStatus(t, rr, 409)
	if !strings.Contains(rr.Body.String(), "browser limit") {
		t.Errorf("expected 'browser limit' in body, got: %s", rr.Body.String())
	}
}

func TestEndpointCap(t *testing.T) {
	defer setupTestDB(t)()
	subToken, ownerEndpoint := fixtureRegistered(t, "alice")

	for i := 0; i < maxEndpointsPerProfile; i++ {
		fixtureEndpoint(t, "alice", subToken)
	}

	r := httptest.NewRequest("POST", "/api/profile/alice/endpoints", nil)
	withBrowserEndpoint(r, ownerEndpoint)
	withPathValue(r, "username", "alice")
	rr := serve(handleCreateEndpoint, r)
	assertStatus(t, rr, 409)
	if !strings.Contains(rr.Body.String(), "endpoint limit") {
		t.Errorf("expected 'endpoint limit' in body, got: %s", rr.Body.String())
	}
}

func TestFormCap(t *testing.T) {
	defer setupTestDB(t)()
	subToken, ownerEndpoint := fixtureRegistered(t, "alice")

	for i := 0; i < maxFormsPerProfile; i++ {
		fixtureForm(t, "alice", subToken)
	}

	r := httptest.NewRequest("POST", "/api/profile/alice/forms", nil)
	withBrowserEndpoint(r, ownerEndpoint)
	withPathValue(r, "username", "alice")
	rr := serve(handleCreateForm, r)
	assertStatus(t, rr, 409)
	if !strings.Contains(rr.Body.String(), "form limit") {
		t.Errorf("expected 'form limit' in body, got: %s", rr.Body.String())
	}
}
