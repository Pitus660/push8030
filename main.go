package main

import (
	"bytes"
	"crypto/rand"
	"embed"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"html/template"
	"log"
	"math/big"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	webpush "github.com/SherClockHolmes/webpush-go"
	bolt "go.etcd.io/bbolt"
)

//go:embed static
var staticFiles embed.FS

var (
	db               *bolt.DB
	vapidPriv        string
	vapidPub         string
	profileTmpl      *template.Template
	formTmpl         *template.Template
	sendNotification = webpush.SendNotification
)

var (
	bucketHomes      = []byte("homes")
	bucketSubs       = []byte("subs")
	bucketEndpIdx    = []byte("endpoints_index")
	bucketSendEndps  = []byte("send_endpoints")
	bucketPaircodes  = []byte("paircodes")
	bucketVapid      = []byte("vapid")
	bucketFormTokens   = []byte("form_tokens")   // formToken → endpointToken
	bucketEndpEvents    = []byte("endp_events")    // endpoint invocation timestamps
	bucketBrowserEvents = []byte("browser_events") // browser push timestamps
	bucketFormEvents    = []byte("form_events")    // web form submission timestamps
)

// --- Resource caps ---

const (
	maxBrowsersPerProfile = 30
	maxEndpointsPerProfile = 5
)

// --- Rate limiting ---

type rateLimit struct {
	count  int
	window time.Duration
}

type rateLimiter struct {
	mu      sync.Mutex
	windows map[string][]time.Time
}

var globalRL = &rateLimiter{windows: make(map[string][]time.Time)}

// allow returns true if the request should be permitted under all given limits,
// recording the current timestamp if so.
func (rl *rateLimiter) allow(key string, limits []rateLimit) bool {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	now := time.Now()
	times := rl.windows[key]

	maxWindow := time.Duration(0)
	for _, l := range limits {
		if l.window > maxWindow {
			maxWindow = l.window
		}
	}
	cutoff := now.Add(-maxWindow)
	start := 0
	for start < len(times) && times[start].Before(cutoff) {
		start++
	}
	times = times[start:]

	for _, l := range limits {
		wCutoff := now.Add(-l.window)
		count := 0
		for _, t := range times {
			if !t.Before(wCutoff) {
				count++
			}
		}
		if count >= l.count {
			rl.windows[key] = times
			return false
		}
	}
	rl.windows[key] = append(times, now)
	return true
}

// cleanup removes stale keys to prevent unbounded memory growth.
func (rl *rateLimiter) cleanup() {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	cutoff := time.Now().Add(-25 * time.Hour)
	for k, times := range rl.windows {
		if len(times) == 0 || times[len(times)-1].Before(cutoff) {
			delete(rl.windows, k)
		}
	}
}

var (
	// Registration, join, and guest subscribe: keyed by client IP.
	limitsRegistration = []rateLimit{
		{3, time.Minute},
		{20, time.Hour},
		{50, 24 * time.Hour},
	}
	// Send endpoint invocations: keyed by endpoint token.
	limitsSend = []rateLimit{
		{10, time.Second},
		{100, time.Minute},
		{500, time.Hour},
		{2000, 24 * time.Hour},
	}
	// Web form submissions: keyed by client IP.
	limitsFormSend = []rateLimit{
		{3, time.Second},
		{20, time.Minute},
		{100, time.Hour},
		{500, 24 * time.Hour},
	}
)

// clientIP returns the originating IP for a request, respecting X-Forwarded-For.
func clientIP(r *http.Request) string {
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		if idx := strings.Index(xff, ","); idx >= 0 {
			return strings.TrimSpace(xff[:idx])
		}
		return strings.TrimSpace(xff)
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// --- Data types ---

type homeRecord struct {
	CreatedAt            time.Time `json:"created_at"`
	GuestSignupsDisabled bool      `json:"guest_signups_disabled,omitempty"`
	VAPIDPublicKey       string    `json:"vapid_public_key,omitempty"`
	VAPIDPrivateKey      string    `json:"vapid_private_key,omitempty"`
	SetupToken           string    `json:"setup_token,omitempty"`
}

type subRecord struct {
	Sub            webpush.Subscription `json:"sub"`
	Username       string               `json:"username"`
	Label          string               `json:"label"`
	CreatedAt      time.Time            `json:"created_at"`
	IsGuest        bool                 `json:"is_guest,omitempty"`
	LastPushStatus int                  `json:"last_push_status,omitempty"`
	LastPushAt     *time.Time           `json:"last_push_at,omitempty"`
	PushCount      int64                `json:"push_count,omitempty"`
}

type RequestFormat string

const (
	RequestFormatJSON    RequestFormat = "json"
	RequestFormatForm    RequestFormat = "form"
	RequestFormatHeaders RequestFormat = "headers"
)

type AuthType string

const (
	AuthTypeNone       AuthType = "none"
	AuthTypeHeader     AuthType = "header"
	AuthTypeQueryParam AuthType = "query"
)

type FieldConfig struct {
	Value    string `json:"value"`
	Override bool   `json:"override"`
}

type EndpointConfig struct {
	Msg           FieldConfig   `json:"msg"`
	Title         FieldConfig   `json:"title"`
	TTL           FieldConfig   `json:"ttl"`
	Urgency       FieldConfig   `json:"urgency"`
	Topic         FieldConfig   `json:"topic"`
	Icon          FieldConfig   `json:"icon"`
	URL           FieldConfig   `json:"url"`
	Tag           FieldConfig   `json:"tag"`
	RequestFormat RequestFormat `json:"request_format"`
	AuthType      AuthType      `json:"auth_type"`
	AuthKey       string        `json:"auth_key"`
	AuthValue     string        `json:"auth_value"`
}

type sendEndpRecord struct {
	Name          string         `json:"name"`
	Username      string         `json:"username"`
	BrowserTokens []string       `json:"browser_tokens"`
	CreatedAt     time.Time      `json:"created_at"`
	Config        EndpointConfig `json:"config"`
	FormToken     string         `json:"form_token,omitempty"` // empty = form disabled
	SendCount     int64          `json:"send_count,omitempty"`
	FormCount     int64          `json:"form_count,omitempty"`
}

type pairCodeRecord struct {
	Username  string    `json:"username"`
	ExpiresAt time.Time `json:"expires_at"`
}

// --- API response types ---

type browserInfo struct {
	Token          string               `json:"token"`
	Label          string               `json:"label"`
	CreatedAt      time.Time            `json:"created_at"`
	IsCurrent      bool                 `json:"is_current"`
	IsGuest        bool                 `json:"is_guest,omitempty"`
	LastPushStatus int                  `json:"last_push_status"`
	LastPushAt     *time.Time           `json:"last_push_at,omitempty"`
	PushCount      int64                `json:"push_count"`
	PushCountHour  int64                `json:"push_count_hour"`
	Sub            *webpush.Subscription `json:"sub,omitempty"`
}

type sendResult struct {
	token      string
	sent       bool
	gone       bool // 410 or 404
	statusCode int  // 0 = network error (no HTTP response)
}

type endpointInfo struct {
	Token         string         `json:"token"`
	Name          string         `json:"name"`
	URL           string         `json:"url"`
	FormURL       string         `json:"form_url,omitempty"`
	BrowserTokens []string       `json:"browser_tokens"`
	CreatedAt     time.Time      `json:"created_at"`
	Config        EndpointConfig `json:"config"`
	SendCount     int64          `json:"send_count"`
	SendCountHour int64          `json:"send_count_hour"`
	FormCount     int64          `json:"form_count"`
	FormCountHour int64          `json:"form_count_hour"`
}

func initTemplates() error {
	tmplData, err := staticFiles.ReadFile("static/profile.html")
	if err != nil {
		return err
	}
	profileTmpl = template.Must(template.New("profile").Parse(string(tmplData)))

	formData, err := staticFiles.ReadFile("static/form.html")
	if err != nil {
		return err
	}
	formTmpl = template.Must(template.New("form").Parse(string(formData)))
	return nil
}

func initDB(path string) error {
	globalRL = &rateLimiter{windows: make(map[string][]time.Time)}
	var err error
	db, err = bolt.Open(path, 0600, nil)
	if err != nil {
		return err
	}
	return db.Update(func(tx *bolt.Tx) error {
		for _, b := range [][]byte{bucketHomes, bucketSubs, bucketEndpIdx, bucketSendEndps, bucketPaircodes, bucketVapid, bucketFormTokens, bucketEndpEvents, bucketBrowserEvents, bucketFormEvents} {
			if _, err := tx.CreateBucketIfNotExists(b); err != nil {
				return err
			}
		}
		b := tx.Bucket(bucketVapid)
		priv := b.Get([]byte("private"))
		pub := b.Get([]byte("public"))
		if priv == nil || pub == nil {
			privKey, pubKey, err := webpush.GenerateVAPIDKeys()
			if err != nil {
				return err
			}
			if err := b.Put([]byte("private"), []byte(privKey)); err != nil {
				return err
			}
			if err := b.Put([]byte("public"), []byte(pubKey)); err != nil {
				return err
			}
			vapidPriv = privKey
			vapidPub = pubKey
			log.Println("Generated new VAPID keys")
		} else {
			vapidPriv = string(priv)
			vapidPub = string(pub)
		}
		return nil
	})
}

func newMux() *http.ServeMux {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /{$}", handleIndex)
	mux.HandleFunc("GET /docs", handleDocs)
	mux.HandleFunc("GET /sw.js", handleSW)
	mux.HandleFunc("GET /api/vapid-public-key", handleVapidKey)
	mux.HandleFunc("GET /api/join-key", handleJoinKey)

	mux.HandleFunc("POST /api/check-browser", handleCheckBrowser)
	mux.HandleFunc("POST /api/register", handleRegister)
	mux.HandleFunc("POST /api/recover", handleRecover)
	mux.HandleFunc("POST /api/join", handleJoin)

	mux.HandleFunc("GET /{username}", handleProfilePage)
	mux.HandleFunc("GET /{username}/{formToken}", handleFormPage)

	mux.HandleFunc("GET /api/form/{username}/{formToken}", handleGetFormConfig)
	mux.HandleFunc("POST /api/form/{username}/{formToken}/send", handleFormSend)

	mux.HandleFunc("GET /api/profile/{username}/vapid-public-key", handleProfileVapidKey)
	mux.HandleFunc("GET /api/profile/{username}/vapid-keys", handleProfileVapidKeys)
	mux.HandleFunc("POST /api/profile/{username}/complete-setup", handleCompleteSetup)

	mux.HandleFunc("POST /api/profile/{username}/subscribe", handleGuestSubscribe)
	mux.HandleFunc("DELETE /api/profile/{username}/subscribe", handleGuestUnsubscribe)

	mux.HandleFunc("GET /api/profile/{username}/settings", handleGetSettings)
	mux.HandleFunc("PUT /api/profile/{username}/settings", handleUpdateSettings)

	mux.HandleFunc("POST /api/profile/{username}/link-code", handleLinkCode)
	mux.HandleFunc("GET /api/profile/{username}/browsers", handleListBrowsers)
	mux.HandleFunc("PATCH /api/profile/{username}/browsers/{subToken}", handleUpdateBrowser)
	mux.HandleFunc("DELETE /api/profile/{username}/browsers/{subToken}", handleDeleteBrowser)
	mux.HandleFunc("DELETE /api/profile/{username}/browsers", handlePruneBrowsers)
	mux.HandleFunc("GET /api/profile/{username}/endpoints", handleListEndpoints)
	mux.HandleFunc("POST /api/profile/{username}/endpoints", handleCreateEndpoint)
	mux.HandleFunc("PATCH /api/profile/{username}/endpoints/{endpointToken}", handleUpdateEndpoint)
	mux.HandleFunc("PUT /api/profile/{username}/endpoints/{endpointToken}/config", handleUpdateEndpointConfig)
	mux.HandleFunc("POST /api/profile/{username}/endpoints/{endpointToken}/form", handleEnableForm)
	mux.HandleFunc("PATCH /api/profile/{username}/endpoints/{endpointToken}/form", handleUpdateFormToken)
	mux.HandleFunc("DELETE /api/profile/{username}/endpoints/{endpointToken}/form", handleDisableForm)
	mux.HandleFunc("DELETE /api/profile/{username}/endpoints/{endpointToken}", handleDeleteEndpoint)

	mux.HandleFunc("POST /api/send/{endpointToken}", handleSend)

	return mux
}

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	dbPath := os.Getenv("DB_PATH")
	if dbPath == "" {
		dbPath = "webnotify.db"
	}

	if err := initTemplates(); err != nil {
		log.Fatal("profile template:", err)
	}
	if err := initDB(dbPath); err != nil {
		log.Fatal("DB init:", err)
	}
	defer db.Close()

	go func() {
		for range time.Tick(time.Hour) {
			globalRL.cleanup()
		}
	}()

	log.Printf("Listening on :%s", port)
	log.Fatal(http.ListenAndServe(":"+port, newMux()))
}

// --- Static handlers ---

func handleIndex(w http.ResponseWriter, r *http.Request) {
	data, err := staticFiles.ReadFile("static/index.html")
	if err != nil {
		http.Error(w, "not found", 404)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write(data)
}

func handleDocs(w http.ResponseWriter, r *http.Request) {
	data, err := staticFiles.ReadFile("static/docs.html")
	if err != nil {
		http.Error(w, "not found", 404)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write(data)
}

func handleSW(w http.ResponseWriter, r *http.Request) {
	data, err := staticFiles.ReadFile("static/sw.js")
	if err != nil {
		http.Error(w, "not found", 404)
		return
	}
	w.Header().Set("Content-Type", "application/javascript")
	w.Header().Set("Service-Worker-Allowed", "/")
	w.Write(data)
}

func handleVapidKey(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"publicKey": vapidPub})
}

func handleProfileVapidKey(w http.ResponseWriter, r *http.Request) {
	username := r.PathValue("username")
	pubKey := vapidPub // fallback for profiles without per-profile keys
	db.View(func(tx *bolt.Tx) error {
		data := tx.Bucket(bucketHomes).Get([]byte(username))
		if data == nil {
			return nil
		}
		var home homeRecord
		if json.Unmarshal(data, &home) == nil && home.VAPIDPublicKey != "" {
			pubKey = home.VAPIDPublicKey
		}
		return nil
	})
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"publicKey": pubKey})
}

func handleProfileVapidKeys(w http.ResponseWriter, r *http.Request) {
	username := r.PathValue("username")
	if authBrowser(w, r, username) == "" {
		return
	}
	var pub, priv string
	db.View(func(tx *bolt.Tx) error {
		pub, priv = profileVapidKeys(tx, username)
		return nil
	})
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{
		"public_key":  pub,
		"private_key": priv,
	})
}

func handleJoinKey(w http.ResponseWriter, r *http.Request) {
	code := r.URL.Query().Get("code")
	if code == "" {
		http.Error(w, "missing code", 400)
		return
	}
	pubKey := vapidPub // fallback
	db.View(func(tx *bolt.Tx) error {
		codeData := tx.Bucket(bucketPaircodes).Get([]byte(code))
		if codeData == nil {
			return nil
		}
		var rec pairCodeRecord
		if err := json.Unmarshal(codeData, &rec); err != nil {
			return nil
		}
		if time.Now().After(rec.ExpiresAt) {
			return nil
		}
		homeData := tx.Bucket(bucketHomes).Get([]byte(rec.Username))
		if homeData == nil {
			return nil
		}
		var home homeRecord
		if json.Unmarshal(homeData, &home) == nil && home.VAPIDPublicKey != "" {
			pubKey = home.VAPIDPublicKey
		}
		return nil
	})
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"publicKey": pubKey})
}

func handleProfilePage(w http.ResponseWriter, r *http.Request) {
	username := r.PathValue("username")
	var exists bool
	var rec homeRecord
	db.View(func(tx *bolt.Tx) error {
		data := tx.Bucket(bucketHomes).Get([]byte(username))
		if data == nil {
			return nil
		}
		exists = true
		json.Unmarshal(data, &rec)
		return nil
	})
	if !exists {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	profileTmpl.Execute(w, map[string]any{
		"Username":           username,
		"GuestSignupsEnabled": !rec.GuestSignupsDisabled,
	})
}

// --- Browser registration ---

func handleCheckBrowser(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Endpoint string `json:"endpoint"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Endpoint == "" {
		http.Error(w, "invalid request", 400)
		return
	}

	var username string
	var isGuest bool
	db.View(func(tx *bolt.Tx) error {
		subToken := tx.Bucket(bucketEndpIdx).Get([]byte(req.Endpoint))
		if subToken == nil {
			return nil
		}
		subData := tx.Bucket(bucketSubs).Get(subToken)
		if subData == nil {
			return nil
		}
		var sub subRecord
		if err := json.Unmarshal(subData, &sub); err != nil {
			return nil
		}
		username = sub.Username
		isGuest = sub.IsGuest
		return nil
	})

	w.Header().Set("Content-Type", "application/json")
	if username != "" {
		json.NewEncoder(w).Encode(map[string]interface{}{"registered": true, "username": username, "isGuest": isGuest})
	} else {
		json.NewEncoder(w).Encode(map[string]interface{}{"registered": false})
	}
}

func handleRegister(w http.ResponseWriter, r *http.Request) {
	if !globalRL.allow("register:"+clientIP(r), limitsRegistration) {
		http.Error(w, "too many requests", 429)
		return
	}
	var req struct {
		Username string `json:"username"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON", 400)
		return
	}
	if !validUsername(req.Username) {
		http.Error(w, "invalid username: 2-32 chars, letters/numbers/hyphens/underscores only, and must not be a reserved name", 400)
		return
	}

	privKey, pubKey, err := webpush.GenerateVAPIDKeys()
	if err != nil {
		http.Error(w, "server error", 500)
		return
	}
	setupToken, err := generateToken()
	if err != nil {
		http.Error(w, "server error", 500)
		return
	}

	now := time.Now()
	err = db.Update(func(tx *bolt.Tx) error {
		if tx.Bucket(bucketHomes).Get([]byte(req.Username)) != nil {
			return fmt.Errorf("username taken")
		}
		homeData, _ := json.Marshal(homeRecord{
			CreatedAt:       now,
			VAPIDPublicKey:  pubKey,
			VAPIDPrivateKey: privKey,
			SetupToken:      setupToken,
		})
		return tx.Bucket(bucketHomes).Put([]byte(req.Username), homeData)
	})

	if err != nil {
		switch err.Error() {
		case "username taken":
			http.Error(w, "Username already taken", 409)
		default:
			log.Printf("register error: %v", err)
			http.Error(w, "server error", 500)
		}
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(201)
	json.NewEncoder(w).Encode(map[string]string{
		"publicKey":  pubKey,
		"setupToken": setupToken,
	})
}

func handleCompleteSetup(w http.ResponseWriter, r *http.Request) {
	username := r.PathValue("username")

	var req struct {
		Subscription webpush.Subscription `json:"subscription"`
		SetupToken   string               `json:"setupToken"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON", 400)
		return
	}
	if req.Subscription.Endpoint == "" || req.SetupToken == "" {
		http.Error(w, "missing fields", 400)
		return
	}

	subToken, err := generateToken()
	if err != nil {
		http.Error(w, "server error", 500)
		return
	}

	label := labelFromUA(r.Header.Get("User-Agent"))
	now := time.Now()

	err = db.Update(func(tx *bolt.Tx) error {
		homeData := tx.Bucket(bucketHomes).Get([]byte(username))
		if homeData == nil {
			return fmt.Errorf("not found")
		}
		var home homeRecord
		if err := json.Unmarshal(homeData, &home); err != nil {
			return err
		}
		if home.SetupToken == "" || home.SetupToken != req.SetupToken {
			return fmt.Errorf("invalid setup token")
		}
		if tx.Bucket(bucketEndpIdx).Get([]byte(req.Subscription.Endpoint)) != nil {
			return fmt.Errorf("browser already registered")
		}

		home.SetupToken = ""
		updatedHome, _ := json.Marshal(home)
		if err := tx.Bucket(bucketHomes).Put([]byte(username), updatedHome); err != nil {
			return err
		}

		subData, _ := json.Marshal(subRecord{
			Sub:       req.Subscription,
			Username:  username,
			Label:     label,
			CreatedAt: now,
		})
		if err := tx.Bucket(bucketSubs).Put([]byte(subToken), subData); err != nil {
			return err
		}
		return tx.Bucket(bucketEndpIdx).Put([]byte(req.Subscription.Endpoint), []byte(subToken))
	})

	if err != nil {
		switch err.Error() {
		case "not found":
			http.Error(w, "profile not found", 404)
		case "invalid setup token":
			http.Error(w, "invalid or expired setup token", 400)
		case "browser already registered":
			http.Error(w, "This browser is already registered", 409)
		default:
			log.Printf("complete-setup error: %v", err)
			http.Error(w, "server error", 500)
		}
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"username": username})
}

func handleRecover(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Subscription webpush.Subscription `json:"subscription"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Subscription.Endpoint == "" {
		http.Error(w, "invalid request", 400)
		return
	}

	var username string
	db.View(func(tx *bolt.Tx) error {
		subToken := tx.Bucket(bucketEndpIdx).Get([]byte(req.Subscription.Endpoint))
		if subToken == nil {
			return nil
		}
		subData := tx.Bucket(bucketSubs).Get(subToken)
		if subData == nil {
			return nil
		}
		var sub subRecord
		if err := json.Unmarshal(subData, &sub); err != nil {
			return nil
		}
		username = sub.Username
		return nil
	})

	if username == "" {
		http.Error(w, "browser not registered", 404)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"username": username})
}

func handleJoin(w http.ResponseWriter, r *http.Request) {
	if !globalRL.allow("register:"+clientIP(r), limitsRegistration) {
		http.Error(w, "too many requests", 429)
		return
	}
	var req struct {
		Subscription webpush.Subscription `json:"subscription"`
		Code         string               `json:"code"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON", 400)
		return
	}
	if req.Subscription.Endpoint == "" || req.Code == "" {
		http.Error(w, "missing fields", 400)
		return
	}

	subToken, err := generateToken()
	if err != nil {
		http.Error(w, "server error", 500)
		return
	}

	label := labelFromUA(r.Header.Get("User-Agent"))
	now := time.Now()

	var username string
	err = db.Update(func(tx *bolt.Tx) error {
		codeData := tx.Bucket(bucketPaircodes).Get([]byte(req.Code))
		if codeData == nil {
			return fmt.Errorf("invalid code")
		}
		var code pairCodeRecord
		if err := json.Unmarshal(codeData, &code); err != nil {
			return fmt.Errorf("invalid code")
		}
		if time.Now().After(code.ExpiresAt) {
			tx.Bucket(bucketPaircodes).Delete([]byte(req.Code))
			return fmt.Errorf("code expired")
		}
		username = code.Username

		if tx.Bucket(bucketEndpIdx).Get([]byte(req.Subscription.Endpoint)) != nil {
			return fmt.Errorf("browser already registered")
		}

		browserCount := 0
		tx.Bucket(bucketSubs).ForEach(func(_, v []byte) error { //nolint:errcheck
			var s subRecord
			if json.Unmarshal(v, &s) == nil && s.Username == username {
				browserCount++
			}
			return nil
		})
		if browserCount >= maxBrowsersPerProfile {
			return fmt.Errorf("browser limit reached")
		}

		subData, _ := json.Marshal(subRecord{
			Sub:       req.Subscription,
			Username:  username,
			Label:     label,
			CreatedAt: now,
		})
		if err := tx.Bucket(bucketSubs).Put([]byte(subToken), subData); err != nil {
			return err
		}
		if err := tx.Bucket(bucketEndpIdx).Put([]byte(req.Subscription.Endpoint), []byte(subToken)); err != nil {
			return err
		}
		return tx.Bucket(bucketPaircodes).Delete([]byte(req.Code))
	})

	if err != nil {
		switch err.Error() {
		case "invalid code":
			http.Error(w, "Invalid code", 400)
		case "code expired":
			http.Error(w, "Code has expired", 400)
		case "browser already registered":
			http.Error(w, "This browser is already registered", 409)
		case "browser limit reached":
			http.Error(w, fmt.Sprintf("browser limit reached: maximum %d browsers per profile", maxBrowsersPerProfile), 409)
		default:
			log.Printf("join error: %v", err)
			http.Error(w, "server error", 500)
		}
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"username": username})
}

// --- Auth helper ---

// authBrowser validates X-Browser-Endpoint header belongs to username.
// Returns the subToken if valid, writes 403 and returns "" otherwise.
func authBrowser(w http.ResponseWriter, r *http.Request, username string) string {
	endpoint := r.Header.Get("X-Browser-Endpoint")
	if endpoint == "" {
		http.Error(w, "missing X-Browser-Endpoint header", 403)
		return ""
	}

	var subToken string
	db.View(func(tx *bolt.Tx) error {
		tok := tx.Bucket(bucketEndpIdx).Get([]byte(endpoint))
		if tok == nil {
			return nil
		}
		subData := tx.Bucket(bucketSubs).Get(tok)
		if subData == nil {
			return nil
		}
		var sub subRecord
		if err := json.Unmarshal(subData, &sub); err != nil {
			return nil
		}
		if sub.Username == username && !sub.IsGuest {
			subToken = string(tok)
		}
		return nil
	})

	if subToken == "" {
		http.Error(w, "forbidden", 403)
		return ""
	}
	return subToken
}

// --- Profile API handlers ---

func handleLinkCode(w http.ResponseWriter, r *http.Request) {
	username := r.PathValue("username")
	if authBrowser(w, r, username) == "" {
		return
	}

	code, err := generatePairCode()
	if err != nil {
		http.Error(w, "server error", 500)
		return
	}

	expiresAt := time.Now().Add(5 * time.Minute)
	codeData, _ := json.Marshal(pairCodeRecord{Username: username, ExpiresAt: expiresAt})

	if err := db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketPaircodes).Put([]byte(code), codeData)
	}); err != nil {
		http.Error(w, "server error", 500)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"code":      code,
		"expiresAt": expiresAt,
	})
}

func handleListBrowsers(w http.ResponseWriter, r *http.Request) {
	username := r.PathValue("username")
	currentSubToken := authBrowser(w, r, username)
	if currentSubToken == "" {
		return
	}

	var browsers []browserInfo
	db.View(func(tx *bolt.Tx) error {
		evb := tx.Bucket(bucketBrowserEvents)
		return tx.Bucket(bucketSubs).ForEach(func(k, v []byte) error {
			var sub subRecord
			if err := json.Unmarshal(v, &sub); err != nil || sub.Username != username {
				return nil
			}
			token := string(k)
			info := browserInfo{
				Token:          token,
				Label:          sub.Label,
				CreatedAt:      sub.CreatedAt,
				IsCurrent:      token == currentSubToken,
				IsGuest:        sub.IsGuest,
				LastPushStatus: sub.LastPushStatus,
				LastPushAt:     sub.LastPushAt,
				PushCount:      sub.PushCount,
				PushCountHour:  countRecentEvents(evb, token, time.Hour),
			}
			if !sub.IsGuest {
				subCopy := sub.Sub
				info.Sub = &subCopy
			}
			browsers = append(browsers, info)
			return nil
		})
	})

	if browsers == nil {
		browsers = []browserInfo{}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(browsers)
}

func handleUpdateBrowser(w http.ResponseWriter, r *http.Request) {
	username := r.PathValue("username")
	if authBrowser(w, r, username) == "" {
		return
	}
	subToken := r.PathValue("subToken")

	var req struct {
		Label string `json:"label"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Label == "" {
		http.Error(w, "invalid request", 400)
		return
	}

	err := db.Update(func(tx *bolt.Tx) error {
		subData := tx.Bucket(bucketSubs).Get([]byte(subToken))
		if subData == nil {
			return fmt.Errorf("not found")
		}
		var sub subRecord
		if err := json.Unmarshal(subData, &sub); err != nil {
			return err
		}
		if sub.Username != username {
			return fmt.Errorf("forbidden")
		}
		sub.Label = req.Label
		updated, _ := json.Marshal(sub)
		return tx.Bucket(bucketSubs).Put([]byte(subToken), updated)
	})

	if err != nil {
		switch err.Error() {
		case "not found":
			http.Error(w, "browser not found", 404)
		case "forbidden":
			http.Error(w, "forbidden", 403)
		default:
			http.Error(w, "server error", 500)
		}
		return
	}
	w.WriteHeader(204)
}

func handleDeleteBrowser(w http.ResponseWriter, r *http.Request) {
	username := r.PathValue("username")
	if authBrowser(w, r, username) == "" {
		return
	}
	subToken := r.PathValue("subToken")

	err := db.Update(func(tx *bolt.Tx) error {
		subData := tx.Bucket(bucketSubs).Get([]byte(subToken))
		if subData == nil {
			return fmt.Errorf("not found")
		}
		var sub subRecord
		if err := json.Unmarshal(subData, &sub); err != nil {
			return err
		}
		if sub.Username != username {
			return fmt.Errorf("forbidden")
		}

		if err := tx.Bucket(bucketEndpIdx).Delete([]byte(sub.Sub.Endpoint)); err != nil {
			return err
		}
		if err := tx.Bucket(bucketSubs).Delete([]byte(subToken)); err != nil {
			return err
		}

		// Remove from any send_endpoints that reference this subToken
		if err := tx.Bucket(bucketSendEndps).ForEach(func(k, v []byte) error {
			var ep sendEndpRecord
			if err := json.Unmarshal(v, &ep); err != nil || ep.Username != username {
				return nil
			}
			newTokens := make([]string, 0, len(ep.BrowserTokens))
			changed := false
			for _, bt := range ep.BrowserTokens {
				if bt == subToken {
					changed = true
				} else {
					newTokens = append(newTokens, bt)
				}
			}
			if !changed {
				return nil
			}
			ep.BrowserTokens = newTokens
			updated, _ := json.Marshal(ep)
			return tx.Bucket(bucketSendEndps).Put(k, updated)
		}); err != nil {
			return err
		}

		// Check if any non-guest browsers remain for this user
		remaining := 0
		tx.Bucket(bucketSubs).ForEach(func(_, v []byte) error {
			var s subRecord
			if json.Unmarshal(v, &s) == nil && s.Username == username && !s.IsGuest {
				remaining++
			}
			return nil
		})
		if remaining > 0 {
			return nil
		}

		// No owner browsers left — free the username
		if err := tx.Bucket(bucketHomes).Delete([]byte(username)); err != nil {
			return err
		}
		var epKeys [][]byte
		tx.Bucket(bucketSendEndps).ForEach(func(k, v []byte) error {
			var ep sendEndpRecord
			if json.Unmarshal(v, &ep) == nil && ep.Username == username {
				epKeys = append(epKeys, append([]byte{}, k...))
			}
			return nil
		})
		for _, k := range epKeys {
			if err := tx.Bucket(bucketSendEndps).Delete(k); err != nil {
				return err
			}
		}
		// Sweep any remaining guest subRecords for this username
		var guestTokens [][]byte
		tx.Bucket(bucketSubs).ForEach(func(k, v []byte) error {
			var s subRecord
			if json.Unmarshal(v, &s) == nil && s.Username == username && s.IsGuest {
				guestTokens = append(guestTokens, append([]byte{}, k...))
				tx.Bucket(bucketEndpIdx).Delete([]byte(s.Sub.Endpoint))
			}
			return nil
		})
		for _, k := range guestTokens {
			if err := tx.Bucket(bucketSubs).Delete(k); err != nil {
				return err
			}
		}
		return nil
	})

	if err != nil {
		switch err.Error() {
		case "not found":
			http.Error(w, "browser not found", 404)
		case "forbidden":
			http.Error(w, "forbidden", 403)
		default:
			log.Printf("delete browser error: %v", err)
			http.Error(w, "server error", 500)
		}
		return
	}
	w.WriteHeader(204)
}

func handlePruneBrowsers(w http.ResponseWriter, r *http.Request) {
	username := r.PathValue("username")
	if authBrowser(w, r, username) == "" {
		return
	}

	var pruned int
	err := db.Update(func(tx *bolt.Tx) error {
		var deadTokens [][]byte
		tx.Bucket(bucketSubs).ForEach(func(k, v []byte) error {
			var sub subRecord
			if err := json.Unmarshal(v, &sub); err != nil || sub.Username != username {
				return nil
			}
			if sub.LastPushStatus == 410 || sub.LastPushStatus == 404 {
				deadTokens = append(deadTokens, append([]byte{}, k...))
			}
			return nil
		})

		for _, tok := range deadTokens {
			if data := tx.Bucket(bucketSubs).Get(tok); data != nil {
				var sub subRecord
				if json.Unmarshal(data, &sub) == nil {
					tx.Bucket(bucketEndpIdx).Delete([]byte(sub.Sub.Endpoint))
				}
			}
			if err := tx.Bucket(bucketSubs).Delete(tok); err != nil {
				return err
			}
		}

		if len(deadTokens) > 0 {
			deadSet := make(map[string]bool, len(deadTokens))
			for _, t := range deadTokens {
				deadSet[string(t)] = true
			}
			if err := tx.Bucket(bucketSendEndps).ForEach(func(k, v []byte) error {
				var ep sendEndpRecord
				if json.Unmarshal(v, &ep) != nil || ep.Username != username {
					return nil
				}
				newTokens := make([]string, 0, len(ep.BrowserTokens))
				changed := false
				for _, bt := range ep.BrowserTokens {
					if deadSet[bt] {
						changed = true
					} else {
						newTokens = append(newTokens, bt)
					}
				}
				if !changed {
					return nil
				}
				ep.BrowserTokens = newTokens
				updated, _ := json.Marshal(ep)
				return tx.Bucket(bucketSendEndps).Put(k, updated)
			}); err != nil {
				return err
			}
		}

		pruned = len(deadTokens)
		return nil
	})

	if err != nil {
		log.Printf("prune browsers error: %v", err)
		http.Error(w, "server error", 500)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]int{"pruned": pruned})
}

func handleGuestSubscribe(w http.ResponseWriter, r *http.Request) {
	if !globalRL.allow("register:"+clientIP(r), limitsRegistration) {
		http.Error(w, "too many requests", 429)
		return
	}
	username := r.PathValue("username")

	var req struct {
		Subscription webpush.Subscription `json:"subscription"`
		Label        string               `json:"label"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Subscription.Endpoint == "" {
		http.Error(w, "invalid request", 400)
		return
	}

	var profileExists, guestSignupsDisabled bool
	db.View(func(tx *bolt.Tx) error {
		data := tx.Bucket(bucketHomes).Get([]byte(username))
		if data == nil {
			return nil
		}
		profileExists = true
		var rec homeRecord
		if json.Unmarshal(data, &rec) == nil {
			guestSignupsDisabled = rec.GuestSignupsDisabled
		}
		return nil
	})
	if !profileExists {
		http.Error(w, "profile not found", 404)
		return
	}
	if guestSignupsDisabled {
		http.Error(w, "guest signups are disabled for this profile", 403)
		return
	}

	subToken, err := generateToken()
	if err != nil {
		http.Error(w, "server error", 500)
		return
	}

	label := strings.TrimSpace(req.Label)
	if label == "" {
		label = labelFromUA(r.Header.Get("User-Agent"))
	}
	now := time.Now()

	err = db.Update(func(tx *bolt.Tx) error {
		if tx.Bucket(bucketEndpIdx).Get([]byte(req.Subscription.Endpoint)) != nil {
			return fmt.Errorf("already registered")
		}
		browserCount := 0
		tx.Bucket(bucketSubs).ForEach(func(_, v []byte) error { //nolint:errcheck
			var s subRecord
			if json.Unmarshal(v, &s) == nil && s.Username == username {
				browserCount++
			}
			return nil
		})
		if browserCount >= maxBrowsersPerProfile {
			return fmt.Errorf("browser limit reached")
		}
		subData, _ := json.Marshal(subRecord{
			Sub:       req.Subscription,
			Username:  username,
			Label:     label,
			CreatedAt: now,
			IsGuest:   true,
		})
		if err := tx.Bucket(bucketSubs).Put([]byte(subToken), subData); err != nil {
			return err
		}
		return tx.Bucket(bucketEndpIdx).Put([]byte(req.Subscription.Endpoint), []byte(subToken))
	})

	if err != nil {
		switch err.Error() {
		case "already registered":
			http.Error(w, "this browser is already subscribed to a profile", 409)
		case "browser limit reached":
			http.Error(w, fmt.Sprintf("browser limit reached: maximum %d browsers per profile", maxBrowsersPerProfile), 409)
		default:
			log.Printf("guest subscribe error: %v", err)
			http.Error(w, "server error", 500)
		}
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(201)
	json.NewEncoder(w).Encode(map[string]string{"username": username})
}

func handleGuestUnsubscribe(w http.ResponseWriter, r *http.Request) {
	username := r.PathValue("username")

	endpoint := r.Header.Get("X-Browser-Endpoint")
	if endpoint == "" {
		http.Error(w, "missing X-Browser-Endpoint header", 403)
		return
	}

	var subToken string
	var sub subRecord
	db.View(func(tx *bolt.Tx) error {
		tok := tx.Bucket(bucketEndpIdx).Get([]byte(endpoint))
		if tok == nil {
			return nil
		}
		subData := tx.Bucket(bucketSubs).Get(tok)
		if subData == nil {
			return nil
		}
		if err := json.Unmarshal(subData, &sub); err != nil {
			return nil
		}
		if sub.Username == username && sub.IsGuest {
			subToken = string(tok)
		}
		return nil
	})

	if subToken == "" {
		http.Error(w, "forbidden", 403)
		return
	}

	err := db.Update(func(tx *bolt.Tx) error {
		if err := tx.Bucket(bucketEndpIdx).Delete([]byte(endpoint)); err != nil {
			return err
		}
		if err := tx.Bucket(bucketSubs).Delete([]byte(subToken)); err != nil {
			return err
		}
		// Remove from any send_endpoints that reference this subToken
		return tx.Bucket(bucketSendEndps).ForEach(func(k, v []byte) error {
			var ep sendEndpRecord
			if err := json.Unmarshal(v, &ep); err != nil || ep.Username != username {
				return nil
			}
			newTokens := make([]string, 0, len(ep.BrowserTokens))
			changed := false
			for _, bt := range ep.BrowserTokens {
				if bt == subToken {
					changed = true
				} else {
					newTokens = append(newTokens, bt)
				}
			}
			if !changed {
				return nil
			}
			ep.BrowserTokens = newTokens
			updated, _ := json.Marshal(ep)
			return tx.Bucket(bucketSendEndps).Put(k, updated)
		})
	})

	if err != nil {
		log.Printf("guest unsubscribe error: %v", err)
		http.Error(w, "server error", 500)
		return
	}
	w.WriteHeader(204)
}

func handleGetSettings(w http.ResponseWriter, r *http.Request) {
	username := r.PathValue("username")
	if authBrowser(w, r, username) == "" {
		return
	}
	var rec homeRecord
	db.View(func(tx *bolt.Tx) error {
		data := tx.Bucket(bucketHomes).Get([]byte(username))
		if data != nil {
			json.Unmarshal(data, &rec)
		}
		return nil
	})
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]bool{
		"guestSignupsEnabled": !rec.GuestSignupsDisabled,
	})
}

func handleUpdateSettings(w http.ResponseWriter, r *http.Request) {
	username := r.PathValue("username")
	if authBrowser(w, r, username) == "" {
		return
	}
	var req struct {
		GuestSignupsEnabled bool `json:"guestSignupsEnabled"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request", 400)
		return
	}
	err := db.Update(func(tx *bolt.Tx) error {
		data := tx.Bucket(bucketHomes).Get([]byte(username))
		if data == nil {
			return fmt.Errorf("not found")
		}
		var rec homeRecord
		if err := json.Unmarshal(data, &rec); err != nil {
			return err
		}
		rec.GuestSignupsDisabled = !req.GuestSignupsEnabled
		updated, _ := json.Marshal(rec)
		return tx.Bucket(bucketHomes).Put([]byte(username), updated)
	})
	if err != nil {
		log.Printf("update settings error: %v", err)
		http.Error(w, "server error", 500)
		return
	}
	w.WriteHeader(204)
}

func handleListEndpoints(w http.ResponseWriter, r *http.Request) {
	username := r.PathValue("username")
	if authBrowser(w, r, username) == "" {
		return
	}

	var endpoints []endpointInfo
	db.View(func(tx *bolt.Tx) error {
		evb := tx.Bucket(bucketEndpEvents)
		fvb := tx.Bucket(bucketFormEvents)
		return tx.Bucket(bucketSendEndps).ForEach(func(k, v []byte) error {
			var ep sendEndpRecord
			if err := json.Unmarshal(v, &ep); err != nil || ep.Username != username {
				return nil
			}
			applyConfigDefaults(&ep.Config)
			token := string(k)
			browserTokens := ep.BrowserTokens
			if browserTokens == nil {
				browserTokens = []string{}
			}
			var formURL string
			if ep.FormToken != "" {
				formURL = fmt.Sprintf("%s://%s/%s/%s", scheme(r), r.Host, ep.Username, ep.FormToken)
			}
			endpoints = append(endpoints, endpointInfo{
				Token:         token,
				Name:          ep.Name,
				URL:           fmt.Sprintf("%s://%s/api/send/%s", scheme(r), r.Host, token),
				FormURL:       formURL,
				BrowserTokens: browserTokens,
				CreatedAt:     ep.CreatedAt,
				Config:        ep.Config,
				SendCount:     ep.SendCount,
				SendCountHour: countRecentEvents(evb, token, time.Hour),
				FormCount:     ep.FormCount,
				FormCountHour: countRecentEvents(fvb, token, time.Hour),
			})
			return nil
		})
	})

	if endpoints == nil {
		endpoints = []endpointInfo{}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(endpoints)
}

func handleCreateEndpoint(w http.ResponseWriter, r *http.Request) {
	username := r.PathValue("username")
	if authBrowser(w, r, username) == "" {
		return
	}

	endpToken, err := generateToken()
	if err != nil {
		http.Error(w, "server error", 500)
		return
	}

	// Default to all current browser tokens for this user
	var browserTokens []string
	db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketSubs).ForEach(func(k, v []byte) error {
			var sub subRecord
			if err := json.Unmarshal(v, &sub); err != nil || sub.Username != username {
				return nil
			}
			browserTokens = append(browserTokens, string(k))
			return nil
		})
	})
	if browserTokens == nil {
		browserTokens = []string{}
	}

	now := time.Now()
	ep := sendEndpRecord{
		Name:          "New Endpoint",
		Username:      username,
		BrowserTokens: browserTokens,
		CreatedAt:     now,
		Config: EndpointConfig{
			Msg: FieldConfig{Override: true, Value: "Hello World"},
		},
	}
	epData, _ := json.Marshal(ep)

	if err := db.Update(func(tx *bolt.Tx) error {
		count := 0
		tx.Bucket(bucketSendEndps).ForEach(func(_, v []byte) error { //nolint:errcheck
			var ep sendEndpRecord
			if json.Unmarshal(v, &ep) == nil && ep.Username == username {
				count++
			}
			return nil
		})
		if count >= maxEndpointsPerProfile {
			return fmt.Errorf("endpoint limit reached")
		}
		return tx.Bucket(bucketSendEndps).Put([]byte(endpToken), epData)
	}); err != nil {
		switch err.Error() {
		case "endpoint limit reached":
			http.Error(w, fmt.Sprintf("endpoint limit reached: maximum %d endpoints per profile", maxEndpointsPerProfile), 409)
		default:
			http.Error(w, "server error", 500)
		}
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(201)
	json.NewEncoder(w).Encode(endpointInfo{
		Token:         endpToken,
		Name:          ep.Name,
		URL:           fmt.Sprintf("%s://%s/api/send/%s", scheme(r), r.Host, endpToken),
		BrowserTokens: ep.BrowserTokens,
		CreatedAt:     ep.CreatedAt,
		Config:        ep.Config,
	})

}

func handleUpdateEndpoint(w http.ResponseWriter, r *http.Request) {
	username := r.PathValue("username")
	if authBrowser(w, r, username) == "" {
		return
	}
	endpToken := r.PathValue("endpointToken")

	var req struct {
		Name          *string  `json:"name"`
		BrowserTokens []string `json:"browserTokens"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON", 400)
		return
	}

	err := db.Update(func(tx *bolt.Tx) error {
		epData := tx.Bucket(bucketSendEndps).Get([]byte(endpToken))
		if epData == nil {
			return fmt.Errorf("not found")
		}
		var ep sendEndpRecord
		if err := json.Unmarshal(epData, &ep); err != nil {
			return err
		}
		if ep.Username != username {
			return fmt.Errorf("forbidden")
		}
		if req.Name != nil && *req.Name != "" {
			ep.Name = *req.Name
		}
		if req.BrowserTokens != nil {
			for _, bt := range req.BrowserTokens {
				subData := tx.Bucket(bucketSubs).Get([]byte(bt))
				if subData == nil {
					return fmt.Errorf("invalid browser token")
				}
				var sub subRecord
				if err := json.Unmarshal(subData, &sub); err != nil {
					return fmt.Errorf("invalid browser token")
				}
				if sub.Username != username {
					return fmt.Errorf("invalid browser token")
				}
			}
			ep.BrowserTokens = req.BrowserTokens
		}
		updated, _ := json.Marshal(ep)
		return tx.Bucket(bucketSendEndps).Put([]byte(endpToken), updated)
	})

	if err != nil {
		switch err.Error() {
		case "not found":
			http.Error(w, "endpoint not found", 404)
		case "forbidden":
			http.Error(w, "forbidden", 403)
		case "invalid browser token":
			http.Error(w, "one or more browser tokens are invalid or do not belong to this profile", 400)
		default:
			http.Error(w, "server error", 500)
		}
		return
	}
	w.WriteHeader(204)
}

func handleDeleteEndpoint(w http.ResponseWriter, r *http.Request) {
	username := r.PathValue("username")
	if authBrowser(w, r, username) == "" {
		return
	}
	endpToken := r.PathValue("endpointToken")

	err := db.Update(func(tx *bolt.Tx) error {
		epData := tx.Bucket(bucketSendEndps).Get([]byte(endpToken))
		if epData == nil {
			return fmt.Errorf("not found")
		}
		var ep sendEndpRecord
		if err := json.Unmarshal(epData, &ep); err != nil {
			return err
		}
		if ep.Username != username {
			return fmt.Errorf("forbidden")
		}
		if ep.FormToken != "" {
			tx.Bucket(bucketFormTokens).Delete(formBucketKey(ep.Username, ep.FormToken))
		}
		return tx.Bucket(bucketSendEndps).Delete([]byte(endpToken))
	})

	if err != nil {
		switch err.Error() {
		case "not found":
			http.Error(w, "endpoint not found", 404)
		case "forbidden":
			http.Error(w, "forbidden", 403)
		default:
			http.Error(w, "server error", 500)
		}
		return
	}
	w.WriteHeader(204)
}

func handleUpdateEndpointConfig(w http.ResponseWriter, r *http.Request) {
	username := r.PathValue("username")
	if authBrowser(w, r, username) == "" {
		return
	}
	endpToken := r.PathValue("endpointToken")

	var cfg EndpointConfig
	if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
		http.Error(w, "invalid JSON", 400)
		return
	}

	// Validate RequestFormat
	switch cfg.RequestFormat {
	case "", RequestFormatJSON, RequestFormatForm, RequestFormatHeaders:
	default:
		http.Error(w, "invalid request_format", 400)
		return
	}

	// Validate AuthType
	switch cfg.AuthType {
	case "", AuthTypeNone, AuthTypeHeader, AuthTypeQueryParam:
	default:
		http.Error(w, "invalid auth_type", 400)
		return
	}
	if cfg.AuthType != "" && cfg.AuthType != AuthTypeNone {
		if cfg.AuthKey == "" || cfg.AuthValue == "" {
			http.Error(w, "auth_key and auth_value required when auth_type is set", 400)
			return
		}
	}

	// Validate TTL preset
	if cfg.TTL.Value != "" {
		n, err := strconv.Atoi(cfg.TTL.Value)
		if err != nil || n < 0 {
			http.Error(w, "ttl must be a non-negative integer", 400)
			return
		}
	}

	// Validate urgency preset
	switch cfg.Urgency.Value {
	case "", "very-low", "low", "normal", "high":
	default:
		http.Error(w, "urgency must be very-low, low, normal, or high", 400)
		return
	}

	// Validate topic length
	if len(cfg.Topic.Value) > 32 {
		http.Error(w, "topic must be 32 characters or fewer", 400)
		return
	}

	err := db.Update(func(tx *bolt.Tx) error {
		epData := tx.Bucket(bucketSendEndps).Get([]byte(endpToken))
		if epData == nil {
			return fmt.Errorf("not found")
		}
		var ep sendEndpRecord
		if err := json.Unmarshal(epData, &ep); err != nil {
			return err
		}
		if ep.Username != username {
			return fmt.Errorf("forbidden")
		}
		ep.Config = cfg
		updated, _ := json.Marshal(ep)
		return tx.Bucket(bucketSendEndps).Put([]byte(endpToken), updated)
	})

	if err != nil {
		switch err.Error() {
		case "not found":
			http.Error(w, "endpoint not found", 404)
		case "forbidden":
			http.Error(w, "forbidden", 403)
		default:
			http.Error(w, "server error", 500)
		}
		return
	}
	w.WriteHeader(204)
}

// --- Web form handlers ---

func handleEnableForm(w http.ResponseWriter, r *http.Request) {
	username := r.PathValue("username")
	if authBrowser(w, r, username) == "" {
		return
	}
	endpToken := r.PathValue("endpointToken")

	formToken, err := generateToken()
	if err != nil {
		http.Error(w, "server error", 500)
		return
	}

	var formURL string
	err = db.Update(func(tx *bolt.Tx) error {
		epData := tx.Bucket(bucketSendEndps).Get([]byte(endpToken))
		if epData == nil {
			return fmt.Errorf("not found")
		}
		var ep sendEndpRecord
		if err := json.Unmarshal(epData, &ep); err != nil {
			return err
		}
		if ep.Username != username {
			return fmt.Errorf("forbidden")
		}
		// Remove old form token if present
		if ep.FormToken != "" {
			tx.Bucket(bucketFormTokens).Delete(formBucketKey(username, ep.FormToken))
		}
		ep.FormToken = formToken
		if err := tx.Bucket(bucketFormTokens).Put(formBucketKey(username, formToken), []byte(endpToken)); err != nil {
			return err
		}
		updated, _ := json.Marshal(ep)
		if err := tx.Bucket(bucketSendEndps).Put([]byte(endpToken), updated); err != nil {
			return err
		}
		formURL = fmt.Sprintf("%s://%s/%s/%s", scheme(r), r.Host, username, formToken)
		return nil
	})
	if err != nil {
		switch err.Error() {
		case "not found":
			http.Error(w, "endpoint not found", 404)
		case "forbidden":
			http.Error(w, "forbidden", 403)
		default:
			http.Error(w, "server error", 500)
		}
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(201)
	json.NewEncoder(w).Encode(map[string]string{"form_url": formURL})
}

func handleUpdateFormToken(w http.ResponseWriter, r *http.Request) {
	username := r.PathValue("username")
	if authBrowser(w, r, username) == "" {
		return
	}
	endpToken := r.PathValue("endpointToken")

	var req struct {
		Token string `json:"token"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || !validFormToken(req.Token) {
		http.Error(w, "invalid token: 1-64 characters, letters/numbers/hyphens/underscores only", 400)
		return
	}

	var formURL string
	err := db.Update(func(tx *bolt.Tx) error {
		epData := tx.Bucket(bucketSendEndps).Get([]byte(endpToken))
		if epData == nil {
			return fmt.Errorf("not found")
		}
		var ep sendEndpRecord
		if err := json.Unmarshal(epData, &ep); err != nil {
			return err
		}
		if ep.Username != username {
			return fmt.Errorf("forbidden")
		}
		if ep.FormToken == "" {
			return fmt.Errorf("form not enabled")
		}
		// Check new token isn't already taken by another endpoint of this user
		if req.Token != ep.FormToken {
			if tx.Bucket(bucketFormTokens).Get(formBucketKey(username, req.Token)) != nil {
				return fmt.Errorf("token taken")
			}
			tx.Bucket(bucketFormTokens).Delete(formBucketKey(username, ep.FormToken))
			if err := tx.Bucket(bucketFormTokens).Put(formBucketKey(username, req.Token), []byte(endpToken)); err != nil {
				return err
			}
			ep.FormToken = req.Token
			updated, _ := json.Marshal(ep)
			if err := tx.Bucket(bucketSendEndps).Put([]byte(endpToken), updated); err != nil {
				return err
			}
		}
		formURL = fmt.Sprintf("%s://%s/%s/%s", scheme(r), r.Host, username, ep.FormToken)
		return nil
	})
	if err != nil {
		switch err.Error() {
		case "not found":
			http.Error(w, "endpoint not found", 404)
		case "forbidden":
			http.Error(w, "forbidden", 403)
		case "form not enabled":
			http.Error(w, "form is not enabled on this endpoint", 409)
		case "token taken":
			http.Error(w, "that slug is already in use", 409)
		default:
			http.Error(w, "server error", 500)
		}
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"form_url": formURL})
}

func handleDisableForm(w http.ResponseWriter, r *http.Request) {
	username := r.PathValue("username")
	if authBrowser(w, r, username) == "" {
		return
	}
	endpToken := r.PathValue("endpointToken")

	err := db.Update(func(tx *bolt.Tx) error {
		epData := tx.Bucket(bucketSendEndps).Get([]byte(endpToken))
		if epData == nil {
			return fmt.Errorf("not found")
		}
		var ep sendEndpRecord
		if err := json.Unmarshal(epData, &ep); err != nil {
			return err
		}
		if ep.Username != username {
			return fmt.Errorf("forbidden")
		}
		if ep.FormToken != "" {
			tx.Bucket(bucketFormTokens).Delete(formBucketKey(username, ep.FormToken))
			ep.FormToken = ""
		}
		updated, _ := json.Marshal(ep)
		return tx.Bucket(bucketSendEndps).Put([]byte(endpToken), updated)
	})
	if err != nil {
		switch err.Error() {
		case "not found":
			http.Error(w, "endpoint not found", 404)
		case "forbidden":
			http.Error(w, "forbidden", 403)
		default:
			http.Error(w, "server error", 500)
		}
		return
	}
	w.WriteHeader(204)
}

func handleFormPage(w http.ResponseWriter, r *http.Request) {
	username := r.PathValue("username")
	formToken := r.PathValue("formToken")

	var valid bool
	db.View(func(tx *bolt.Tx) error {
		if tx.Bucket(bucketHomes).Get([]byte(username)) == nil {
			return nil
		}
		if tx.Bucket(bucketFormTokens).Get(formBucketKey(username, formToken)) != nil {
			valid = true
		}
		return nil
	})
	if !valid {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	formTmpl.Execute(w, map[string]string{"Username": username, "FormToken": formToken})
}

func handleGetFormConfig(w http.ResponseWriter, r *http.Request) {
	username := r.PathValue("username")
	formToken := r.PathValue("formToken")

	var result map[string]interface{}
	db.View(func(tx *bolt.Tx) error {
		endpToken := tx.Bucket(bucketFormTokens).Get(formBucketKey(username, formToken))
		if endpToken == nil {
			return nil
		}
		epData := tx.Bucket(bucketSendEndps).Get(endpToken)
		if epData == nil {
			return nil
		}
		var ep sendEndpRecord
		if err := json.Unmarshal(epData, &ep); err != nil {
			return nil
		}
		applyConfigDefaults(&ep.Config)
		// Strip auth credentials from public response
		cfg := ep.Config
		cfg.AuthKey = ""
		cfg.AuthValue = ""
		result = map[string]interface{}{
			"name":     ep.Name,
			"username": ep.Username,
			"config":   cfg,
		}
		return nil
	})
	if result == nil {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(result)
}

func updateSubStatus(subTok string, statusCode int, successful bool) {
	now := time.Now()
	db.Update(func(tx *bolt.Tx) error { //nolint:errcheck
		data := tx.Bucket(bucketSubs).Get([]byte(subTok))
		if data == nil {
			return nil
		}
		var sub subRecord
		if err := json.Unmarshal(data, &sub); err != nil {
			return err
		}
		sub.LastPushStatus = statusCode
		sub.LastPushAt = &now
		if successful {
			sub.PushCount++
			appendEvent(tx.Bucket(bucketBrowserEvents), subTok, now) //nolint:errcheck
		}
		updated, err := json.Marshal(sub)
		if err != nil {
			return err
		}
		return tx.Bucket(bucketSubs).Put([]byte(subTok), updated)
	})
}

func handleFormSend(w http.ResponseWriter, r *http.Request) {
	if !globalRL.allow("form:"+clientIP(r), limitsFormSend) {
		http.Error(w, "too many requests", 429)
		return
	}
	username := r.PathValue("username")
	formToken := r.PathValue("formToken")

	var ep sendEndpRecord
	var found bool
	var endpToken string
	var formVapidPub, formVapidPriv string
	db.View(func(tx *bolt.Tx) error {
		endpTokenBytes := tx.Bucket(bucketFormTokens).Get(formBucketKey(username, formToken))
		if endpTokenBytes == nil {
			return nil
		}
		epData := tx.Bucket(bucketSendEndps).Get(endpTokenBytes)
		if epData == nil {
			return nil
		}
		if err := json.Unmarshal(epData, &ep); err != nil {
			return nil
		}
		endpToken = string(endpTokenBytes)
		found = true
		formVapidPub, formVapidPriv = profileVapidKeys(tx, ep.Username)
		return nil
	})
	if !found {
		http.Error(w, "form not found", 404)
		return
	}
	applyConfigDefaults(&ep.Config)

	// Parse body as JSON (form submissions always use JSON)
	caller := map[string]string{}
	var raw map[string]interface{}
	json.NewDecoder(r.Body).Decode(&raw)
	for _, key := range []string{"msg", "title", "ttl", "urgency", "topic", "icon", "url", "tag"} {
		if v, ok := raw[key]; ok {
			caller[key] = fmt.Sprintf("%v", v)
		}
	}

	resolved := map[string]string{
		"msg":     resolveField(caller["msg"], ep.Config.Msg),
		"title":   resolveField(caller["title"], ep.Config.Title),
		"ttl":     resolveField(caller["ttl"], ep.Config.TTL),
		"urgency": resolveField(caller["urgency"], ep.Config.Urgency),
		"topic":   resolveField(caller["topic"], ep.Config.Topic),
		"icon":    resolveField(caller["icon"], ep.Config.Icon),
		"url":     resolveField(caller["url"], ep.Config.URL),
		"tag":     resolveField(caller["tag"], ep.Config.Tag),
	}

	ttl := 86400
	if resolved["ttl"] != "" {
		if n, err := strconv.Atoi(resolved["ttl"]); err == nil && n >= 0 {
			ttl = n
		}
	}
	urgency := webpush.UrgencyNormal
	switch resolved["urgency"] {
	case "very-low":
		urgency = webpush.UrgencyVeryLow
	case "low":
		urgency = webpush.UrgencyLow
	case "high":
		urgency = webpush.UrgencyHigh
	}
	topic := resolved["topic"]
	if len(topic) > 32 {
		topic = topic[:32]
	}

	ch := make(chan sendResult, len(ep.BrowserTokens))

	var wg sync.WaitGroup
	for _, tok := range ep.BrowserTokens {
		wg.Add(1)
		go func(subTok string) {
			defer wg.Done()
			var sub subRecord
			if err := db.View(func(tx *bolt.Tx) error {
				data := tx.Bucket(bucketSubs).Get([]byte(subTok))
				if data == nil {
					return fmt.Errorf("not found")
				}
				return json.Unmarshal(data, &sub)
			}); err != nil {
				ch <- sendResult{token: subTok, sent: false, gone: false, statusCode: 0}
				return
			}
			if sub.LastPushStatus == 410 || sub.LastPushStatus == 404 {
				ch <- sendResult{token: subTok, sent: false, gone: false, statusCode: sub.LastPushStatus}
				return
			}
			title := resolved["title"]
			if title == "" {
				title = sub.Label
			}
			payload, _ := json.Marshal(map[string]any{
				"title": title,
				"body":  resolved["msg"],
				"icon":  resolved["icon"],
				"url":   resolved["url"],
				"tag":   resolved["tag"],
			})
			resp, err := sendNotification(payload, &sub.Sub, &webpush.Options{
				VAPIDPublicKey:  formVapidPub,
				VAPIDPrivateKey: formVapidPriv,
				TTL:             ttl,
				Urgency:         urgency,
				Topic:           topic,
			})
			if err != nil {
				ch <- sendResult{token: subTok, sent: false, gone: false, statusCode: 0}
				return
			}
			defer resp.Body.Close()
			gone := resp.StatusCode == 410 || resp.StatusCode == 404
			successful := !gone && resp.StatusCode < 400
			updateSubStatus(subTok, resp.StatusCode, successful)
			ch <- sendResult{token: subTok, sent: successful, gone: gone, statusCode: resp.StatusCode}
		}(tok)
	}

	wg.Wait()
	close(ch)

	sent, failed := 0, 0
	for sr := range ch {
		if sr.sent {
			sent++
		} else {
			failed++
		}
	}

	nowForm := time.Now()
	db.Update(func(tx *bolt.Tx) error { //nolint:errcheck
		data := tx.Bucket(bucketSendEndps).Get([]byte(endpToken))
		if data == nil {
			return nil
		}
		var rec sendEndpRecord
		if err := json.Unmarshal(data, &rec); err != nil {
			return err
		}
		rec.FormCount++
		updated, err := json.Marshal(rec)
		if err != nil {
			return err
		}
		if err := tx.Bucket(bucketSendEndps).Put([]byte(endpToken), updated); err != nil {
			return err
		}
		return appendEvent(tx.Bucket(bucketFormEvents), endpToken, nowForm)
	})

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]int{"sent": sent, "failed": failed})
}

// --- Event helpers ---

// eventKey builds a BoltDB key: <hex-token(32 bytes)> + 0x00 + <big-endian uint64 nanoseconds(8 bytes)>.
// Keys sort chronologically within a token prefix, enabling efficient range scans.
func eventKey(token string, nanos int64) []byte {
	key := make([]byte, 41)
	copy(key[:32], token)
	key[32] = 0x00
	binary.BigEndian.PutUint64(key[33:], uint64(nanos))
	return key
}

// appendEvent records a timestamp event for token in bucket b, then prunes entries
// older than 2 hours to keep storage bounded.
func appendEvent(b *bolt.Bucket, token string, now time.Time) error {
	if err := b.Put(eventKey(token, now.UnixNano()), nil); err != nil {
		return err
	}
	prefix := append([]byte(token), 0x00)
	cutoff := now.Add(-2 * time.Hour).UnixNano()
	c := b.Cursor()
	var toDelete [][]byte
	for k, _ := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, _ = c.Next() {
		if len(k) < 41 {
			continue
		}
		if int64(binary.BigEndian.Uint64(k[33:])) < cutoff {
			toDelete = append(toDelete, append([]byte{}, k...))
		} else {
			break // keys are sorted; no older entries remain
		}
	}
	for _, k := range toDelete {
		b.Delete(k) //nolint:errcheck
	}
	return nil
}

// countRecentEvents counts events for token in bucket b that occurred within the last d.
func countRecentEvents(b *bolt.Bucket, token string, d time.Duration) int64 {
	prefix := append([]byte(token), 0x00)
	seekKey := eventKey(token, time.Now().Add(-d).UnixNano())
	c := b.Cursor()
	var n int64
	for k, _ := c.Seek(seekKey); k != nil && bytes.HasPrefix(k, prefix); k, _ = c.Next() {
		n++
	}
	return n
}

// --- Send handler ---

// parseIncomingFields reads notification field values from the request
// according to the configured RequestFormat.
func parseIncomingFields(r *http.Request, format RequestFormat) map[string]string {
	fields := map[string]string{}
	switch format {
	case RequestFormatForm:
		r.ParseForm()
		for _, key := range []string{"msg", "title", "ttl", "urgency", "topic", "icon", "url", "tag"} {
			if v := r.FormValue(key); v != "" {
				fields[key] = v
			}
		}
	case RequestFormatHeaders:
		headerMap := map[string]string{
			"msg": "X-Msg", "title": "X-Title", "ttl": "X-Ttl",
			"urgency": "X-Urgency", "topic": "X-Topic", "icon": "X-Icon",
			"url": "X-Url", "tag": "X-Tag",
		}
		for field, header := range headerMap {
			if v := r.Header.Get(header); v != "" {
				fields[field] = v
			}
		}
	default: // json
		var raw map[string]interface{}
		json.NewDecoder(r.Body).Decode(&raw)
		for _, key := range []string{"msg", "title", "ttl", "urgency", "topic", "icon", "url", "tag"} {
			if v, ok := raw[key]; ok {
				fields[key] = fmt.Sprintf("%v", v)
			}
		}
		// Accept "body" as alias for "msg" for backward compatibility
		if fields["msg"] == "" {
			if v, ok := raw["body"]; ok {
				fields["msg"] = fmt.Sprintf("%v", v)
			}
		}
	}
	return fields
}

// resolveField applies preset and override rules to determine the final field value.
// override=true means the caller is allowed to set/override this field.
// override=false with a preset means the preset is fixed and the caller cannot change it.
// override=false with no preset means the field is not exposed to the caller at all.
func resolveField(callerVal string, cfg FieldConfig) string {
	if cfg.Value != "" {
		// Has a preset
		if cfg.Override && callerVal != "" {
			return callerVal // caller overrides preset
		}
		return cfg.Value // preset is fixed
	}
	// No preset: only accept caller value if override is explicitly allowed
	if cfg.Override {
		return callerVal
	}
	return ""
}

// profileVapidKeys returns the VAPID key pair for a profile, falling back to
// the application-wide keys for profiles that pre-date per-profile keys.
func profileVapidKeys(tx *bolt.Tx, username string) (pub, priv string) {
	data := tx.Bucket(bucketHomes).Get([]byte(username))
	if data != nil {
		var home homeRecord
		if json.Unmarshal(data, &home) == nil && home.VAPIDPublicKey != "" && home.VAPIDPrivateKey != "" {
			return home.VAPIDPublicKey, home.VAPIDPrivateKey
		}
	}
	return vapidPub, vapidPriv
}

// applyConfigDefaults normalises endpoints created before per-endpoint config
// was introduced: treat them as having only msg exposed to the caller.
func applyConfigDefaults(cfg *EndpointConfig) {
	if *cfg == (EndpointConfig{}) {
		cfg.Msg.Override = true
	}
}

func handleSend(w http.ResponseWriter, r *http.Request) {
	endpToken := r.PathValue("endpointToken")

	if !globalRL.allow("send:"+endpToken, limitsSend) {
		http.Error(w, "too many requests", 429)
		return
	}

	var ep sendEndpRecord
	var sendVapidPub, sendVapidPriv string
	err := db.View(func(tx *bolt.Tx) error {
		data := tx.Bucket(bucketSendEndps).Get([]byte(endpToken))
		if data == nil {
			return fmt.Errorf("not found")
		}
		if err := json.Unmarshal(data, &ep); err != nil {
			return err
		}
		sendVapidPub, sendVapidPriv = profileVapidKeys(tx, ep.Username)
		return nil
	})
	if err != nil {
		http.Error(w, "endpoint not found", 404)
		return
	}
	applyConfigDefaults(&ep.Config)

	// Auth check
	switch ep.Config.AuthType {
	case AuthTypeHeader:
		if r.Header.Get(ep.Config.AuthKey) != ep.Config.AuthValue {
			http.Error(w, "unauthorized", 401)
			return
		}
	case AuthTypeQueryParam:
		if r.URL.Query().Get(ep.Config.AuthKey) != ep.Config.AuthValue {
			http.Error(w, "unauthorized", 401)
			return
		}
	}

	// Parse incoming fields based on configured format
	caller := parseIncomingFields(r, ep.Config.RequestFormat)

	// Resolve each field applying presets and override rules
	resolved := map[string]string{
		"msg":     resolveField(caller["msg"], ep.Config.Msg),
		"title":   resolveField(caller["title"], ep.Config.Title),
		"ttl":     resolveField(caller["ttl"], ep.Config.TTL),
		"urgency": resolveField(caller["urgency"], ep.Config.Urgency),
		"topic":   resolveField(caller["topic"], ep.Config.Topic),
		"icon":    resolveField(caller["icon"], ep.Config.Icon),
		"url":     resolveField(caller["url"], ep.Config.URL),
		"tag":     resolveField(caller["tag"], ep.Config.Tag),
	}

	// Build webpush options
	ttl := 86400
	if resolved["ttl"] != "" {
		if n, err := strconv.Atoi(resolved["ttl"]); err == nil && n >= 0 {
			ttl = n
		}
	}
	urgency := webpush.UrgencyNormal
	switch resolved["urgency"] {
	case "very-low":
		urgency = webpush.UrgencyVeryLow
	case "low":
		urgency = webpush.UrgencyLow
	case "high":
		urgency = webpush.UrgencyHigh
	}
	topic := resolved["topic"]
	if len(topic) > 32 {
		topic = topic[:32]
	}

	ch := make(chan sendResult, len(ep.BrowserTokens))

	var wg sync.WaitGroup
	for _, tok := range ep.BrowserTokens {
		wg.Add(1)
		go func(subTok string) {
			defer wg.Done()
			var sub subRecord
			if err := db.View(func(tx *bolt.Tx) error {
				data := tx.Bucket(bucketSubs).Get([]byte(subTok))
				if data == nil {
					return fmt.Errorf("not found")
				}
				return json.Unmarshal(data, &sub)
			}); err != nil {
				ch <- sendResult{token: subTok, sent: false, gone: false, statusCode: 0}
				return
			}

			if sub.LastPushStatus == 410 || sub.LastPushStatus == 404 {
				ch <- sendResult{token: subTok, sent: false, gone: false, statusCode: sub.LastPushStatus}
				return
			}

			// Title falls back to browser label if not provided
			title := resolved["title"]
			if title == "" {
				title = sub.Label
			}

			payload, _ := json.Marshal(map[string]any{
				"title": title,
				"body":  resolved["msg"],
				"icon":  resolved["icon"],
				"url":   resolved["url"],
				"tag":   resolved["tag"],
			})

			resp, err := sendNotification(payload, &sub.Sub, &webpush.Options{
				VAPIDPublicKey:  sendVapidPub,
				VAPIDPrivateKey: sendVapidPriv,
				TTL:             ttl,
				Urgency:         urgency,
				Topic:           topic,
			})
			if err != nil {
				log.Printf("push send error for %s: %v", subTok, err)
				ch <- sendResult{token: subTok, sent: false, gone: false, statusCode: 0}
				return
			}
			defer resp.Body.Close()
			gone := resp.StatusCode == 410 || resp.StatusCode == 404
			successful := !gone && resp.StatusCode < 400
			updateSubStatus(subTok, resp.StatusCode, successful)
			ch <- sendResult{token: subTok, sent: successful, gone: gone, statusCode: resp.StatusCode}
		}(tok)
	}

	wg.Wait()
	close(ch)

	sent, failed := 0, 0
	for sr := range ch {
		if sr.sent {
			sent++
		} else {
			failed++
		}
	}

	now := time.Now()
	db.Update(func(tx *bolt.Tx) error { //nolint:errcheck
		data := tx.Bucket(bucketSendEndps).Get([]byte(endpToken))
		if data == nil {
			return nil
		}
		var rec sendEndpRecord
		if err := json.Unmarshal(data, &rec); err != nil {
			return err
		}
		rec.SendCount++
		updated, err := json.Marshal(rec)
		if err != nil {
			return err
		}
		if err := tx.Bucket(bucketSendEndps).Put([]byte(endpToken), updated); err != nil {
			return err
		}
		return appendEvent(tx.Bucket(bucketEndpEvents), endpToken, now)
	})

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]int{"sent": sent, "failed": failed})
}

// --- Helpers ---

func scheme(r *http.Request) string {
	if proto := r.Header.Get("X-Forwarded-Proto"); proto != "" {
		return proto
	}
	if r.TLS != nil {
		return "https"
	}
	return "http"
}

func generateToken() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// formBucketKey namespaces form tokens per user so different profiles can use the same slug.
func formBucketKey(username, formToken string) []byte {
	return []byte(username + "/" + formToken)
}

func validFormToken(t string) bool {
	if len(t) < 1 || len(t) > 64 {
		return false
	}
	for _, c := range t {
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_') {
			return false
		}
	}
	return true
}

func generatePairCode() (string, error) {
	n, err := rand.Int(rand.Reader, big.NewInt(1000000))
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%06d", n.Int64()), nil
}

// reservedUsernames blocks names that conflict with top-level routes or are
// administratively sensitive. Comparison is case-insensitive.
var reservedUsernames = map[string]struct{}{
	// top-level routes
	"api":  {},
	"docs": {},
	"sw":   {},
	// administrative / privileged names
	"admin":       {},
	"administrator": {},
	"root":        {},
	"superuser":   {},
	"support":     {},
	"help":        {},
	"system":      {},
	"moderator":   {},
	"mod":         {},
	"staff":       {},
	"official":    {},
	"security":    {},
	"webmaster":   {},
	"postmaster":  {},
	"hostmaster":  {},
	"info":        {},
	"contact":     {},
	"noreply":     {},
	"no-reply":    {},
}

func validUsername(u string) bool {
	if len(u) < 2 || len(u) > 32 {
		return false
	}
	for _, c := range u {
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_') {
			return false
		}
	}
	lower := strings.ToLower(u)
	if _, blocked := reservedUsernames[lower]; blocked {
		return false
	}
	return true
}

func labelFromUA(ua string) string {
	browser := "Browser"
	switch {
	case strings.Contains(ua, "Firefox/"):
		browser = "Firefox"
	case strings.Contains(ua, "Edg/"):
		browser = "Edge"
	case strings.Contains(ua, "Chrome/"):
		browser = "Chrome"
	case strings.Contains(ua, "Safari/") && !strings.Contains(ua, "Chrome"):
		browser = "Safari"
	}

	osName := ""
	switch {
	case strings.Contains(ua, "Windows"):
		osName = "Windows"
	case strings.Contains(ua, "Android"):
		osName = "Android"
	case strings.Contains(ua, "iPhone") || strings.Contains(ua, "iPad"):
		osName = "iOS"
	case strings.Contains(ua, "Macintosh") || strings.Contains(ua, "Mac OS"):
		osName = "macOS"
	case strings.Contains(ua, "Linux"):
		osName = "Linux"
	}

	if osName != "" {
		return browser + " on " + osName
	}
	return browser
}
