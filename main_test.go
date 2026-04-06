package main

import (
	"bytes"
	"encoding/json"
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

	r := postJSON(t, "/api/register", map[string]interface{}{
		"username":     "alice",
		"subscription": map[string]string{"endpoint": "https://push.test/ep1"},
	})
	rr := serve(handleRegister, r)
	assertStatus(t, rr, 200)

	var resp map[string]string
	decodeJSON(t, rr, &resp)
	if resp["username"] != "alice" {
		t.Errorf("username = %q, want alice", resp["username"])
	}

	// Verify DB state
	db.View(func(tx *bolt.Tx) error {
		if tx.Bucket(bucketHomes).Get([]byte("alice")) == nil {
			t.Error("homes[alice] missing")
		}
		if tx.Bucket(bucketEndpIdx).Get([]byte("https://push.test/ep1")) == nil {
			t.Error("endpoints_index[ep1] missing")
		}
		return nil
	})
}

func TestHandleRegister_DuplicateUsername(t *testing.T) {
	defer setupTestDB(t)()
	fixtureRegistered(t, "alice")

	r := postJSON(t, "/api/register", map[string]interface{}{
		"username":     "alice",
		"subscription": map[string]string{"endpoint": "https://push.test/ep-new"},
	})
	rr := serve(handleRegister, r)
	assertStatus(t, rr, 409)
	if !strings.Contains(rr.Body.String(), "already taken") {
		t.Errorf("unexpected body: %s", rr.Body.String())
	}
}

func TestHandleRegister_DuplicateEndpoint(t *testing.T) {
	defer setupTestDB(t)()
	_, endpoint := fixtureRegistered(t, "alice")

	r := postJSON(t, "/api/register", map[string]interface{}{
		"username":     "bob",
		"subscription": map[string]string{"endpoint": endpoint},
	})
	rr := serve(handleRegister, r)
	assertStatus(t, rr, 409)
}

func TestHandleRegister_InvalidUsername(t *testing.T) {
	defer setupTestDB(t)()

	for _, username := range []string{"a", "user name", "user.name"} {
		r := postJSON(t, "/api/register", map[string]interface{}{
			"username":     username,
			"subscription": map[string]string{"endpoint": "https://push.test/ep1"},
		})
		rr := serve(handleRegister, r)
		assertStatus(t, rr, 400)
	}
}

func TestHandleRegister_MissingEndpoint(t *testing.T) {
	defer setupTestDB(t)()

	r := postJSON(t, "/api/register", map[string]interface{}{
		"username":     "alice",
		"subscription": map[string]string{"endpoint": ""},
	})
	rr := serve(handleRegister, r)
	assertStatus(t, rr, 400)
}

func TestHandleRegister_MalformedJSON(t *testing.T) {
	defer setupTestDB(t)()

	r := httptest.NewRequest("POST", "/api/register", strings.NewReader("not json"))
	r.Header.Set("Content-Type", "application/json")
	rr := serve(handleRegister, r)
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

func TestHandleSend_GoneSubscription_CleanedUp(t *testing.T) {
	defer setupTestDB(t)()
	subToken, endpoint := fixtureRegistered(t, "alice")
	endpToken := fixtureEndpoint(t, "alice", subToken)

	_, restore := installMockSend(t, 410)
	defer restore()

	r := postJSON(t, "/", map[string]string{"msg": "hi"})
	withPathValue(r, "endpointToken", endpToken)
	rr := serve(handleSend, r)
	assertStatus(t, rr, 200)

	var result map[string]int
	decodeJSON(t, rr, &result)
	if result["failed"] != 1 || result["sent"] != 0 {
		t.Errorf("result = %v, want {sent:0, failed:1}", result)
	}

	db.View(func(tx *bolt.Tx) error {
		if tx.Bucket(bucketSubs).Get([]byte(subToken)) != nil {
			t.Error("gone sub should be deleted from subs")
		}
		if tx.Bucket(bucketEndpIdx).Get([]byte(endpoint)) != nil {
			t.Error("gone sub endpoint should be deleted from index")
		}
		// BrowserTokens in send endpoint should be pruned
		data := tx.Bucket(bucketSendEndps).Get([]byte(endpToken))
		var ep sendEndpRecord
		json.Unmarshal(data, &ep)
		for _, bt := range ep.BrowserTokens {
			if bt == subToken {
				t.Error("gone sub token should be removed from endpoint BrowserTokens")
			}
		}
		return nil
	})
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
	if payload["title"] != "Test Browser" {
		t.Errorf("title = %v, want 'Test Browser' (label fallback)", payload["title"])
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
