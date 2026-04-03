package main

import (
	"crypto/rand"
	"embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"html/template"
	"log"
	"math/big"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	webpush "github.com/SherClockHolmes/webpush-go"
	bolt "go.etcd.io/bbolt"
)

//go:embed static
var staticFiles embed.FS

var (
	db          *bolt.DB
	vapidPriv   string
	vapidPub    string
	profileTmpl *template.Template
)

var (
	bucketHomes     = []byte("homes")
	bucketSubs      = []byte("subs")
	bucketEndpIdx   = []byte("endpoints_index")
	bucketSendEndps = []byte("send_endpoints")
	bucketPaircodes = []byte("paircodes")
	bucketVapid     = []byte("vapid")
)

// --- Data types ---

type homeRecord struct {
	CreatedAt time.Time `json:"created_at"`
}

type subRecord struct {
	Sub       webpush.Subscription `json:"sub"`
	Username  string               `json:"username"`
	Label     string               `json:"label"`
	CreatedAt time.Time            `json:"created_at"`
}

type sendEndpRecord struct {
	Name          string    `json:"name"`
	Username      string    `json:"username"`
	BrowserTokens []string  `json:"browser_tokens"`
	CreatedAt     time.Time `json:"created_at"`
}

type pairCodeRecord struct {
	Username  string    `json:"username"`
	ExpiresAt time.Time `json:"expires_at"`
}

type notifyRequest struct {
	Title string `json:"title"`
	Body  string `json:"body"`
	Icon  string `json:"icon,omitempty"`
	URL   string `json:"url,omitempty"`
}

// --- API response types ---

type browserInfo struct {
	Token     string    `json:"token"`
	Label     string    `json:"label"`
	CreatedAt time.Time `json:"created_at"`
	IsCurrent bool      `json:"is_current"`
}

type endpointInfo struct {
	Token         string    `json:"token"`
	Name          string    `json:"name"`
	URL           string    `json:"url"`
	BrowserTokens []string  `json:"browser_tokens"`
	CreatedAt     time.Time `json:"created_at"`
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

	tmplData, err := staticFiles.ReadFile("static/profile.html")
	if err != nil {
		log.Fatal("profile template:", err)
	}
	profileTmpl = template.Must(template.New("profile").Parse(string(tmplData)))

	db, err = bolt.Open(dbPath, 0600, nil)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	err = db.Update(func(tx *bolt.Tx) error {
		for _, b := range [][]byte{bucketHomes, bucketSubs, bucketEndpIdx, bucketSendEndps, bucketPaircodes, bucketVapid} {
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
	if err != nil {
		log.Fatal("DB init:", err)
	}

	mux := http.NewServeMux()

	mux.HandleFunc("GET /{$}", handleIndex)
	mux.HandleFunc("GET /sw.js", handleSW)
	mux.HandleFunc("GET /api/vapid-public-key", handleVapidKey)

	mux.HandleFunc("POST /api/check-browser", handleCheckBrowser)
	mux.HandleFunc("POST /api/register", handleRegister)
	mux.HandleFunc("POST /api/recover", handleRecover)
	mux.HandleFunc("POST /api/join", handleJoin)

	mux.HandleFunc("GET /{username}", handleProfilePage)

	mux.HandleFunc("POST /api/profile/{username}/link-code", handleLinkCode)
	mux.HandleFunc("GET /api/profile/{username}/browsers", handleListBrowsers)
	mux.HandleFunc("PATCH /api/profile/{username}/browsers/{subToken}", handleUpdateBrowser)
	mux.HandleFunc("DELETE /api/profile/{username}/browsers/{subToken}", handleDeleteBrowser)
	mux.HandleFunc("GET /api/profile/{username}/endpoints", handleListEndpoints)
	mux.HandleFunc("POST /api/profile/{username}/endpoints", handleCreateEndpoint)
	mux.HandleFunc("PATCH /api/profile/{username}/endpoints/{endpointToken}", handleUpdateEndpoint)
	mux.HandleFunc("DELETE /api/profile/{username}/endpoints/{endpointToken}", handleDeleteEndpoint)

	mux.HandleFunc("POST /api/send/{endpointToken}", handleSend)

	log.Printf("Listening on :%s", port)
	log.Fatal(http.ListenAndServe(":"+port, mux))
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

func handleProfilePage(w http.ResponseWriter, r *http.Request) {
	username := r.PathValue("username")
	var exists bool
	db.View(func(tx *bolt.Tx) error {
		exists = tx.Bucket(bucketHomes).Get([]byte(username)) != nil
		return nil
	})
	if !exists {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	profileTmpl.Execute(w, map[string]string{"Username": username})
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
		return nil
	})

	w.Header().Set("Content-Type", "application/json")
	if username != "" {
		json.NewEncoder(w).Encode(map[string]interface{}{"registered": true, "username": username})
	} else {
		json.NewEncoder(w).Encode(map[string]interface{}{"registered": false})
	}
}

func handleRegister(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Subscription webpush.Subscription `json:"subscription"`
		Username     string               `json:"username"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON", 400)
		return
	}
	if req.Subscription.Endpoint == "" {
		http.Error(w, "missing subscription endpoint", 400)
		return
	}
	if !validUsername(req.Username) {
		http.Error(w, "invalid username: 2-32 chars, letters/numbers/hyphens/underscores only", 400)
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
		if tx.Bucket(bucketHomes).Get([]byte(req.Username)) != nil {
			return fmt.Errorf("username taken")
		}
		if tx.Bucket(bucketEndpIdx).Get([]byte(req.Subscription.Endpoint)) != nil {
			return fmt.Errorf("browser already registered")
		}

		homeData, _ := json.Marshal(homeRecord{CreatedAt: now})
		if err := tx.Bucket(bucketHomes).Put([]byte(req.Username), homeData); err != nil {
			return err
		}

		subData, _ := json.Marshal(subRecord{
			Sub:       req.Subscription,
			Username:  req.Username,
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
		case "username taken":
			http.Error(w, "Username already taken", 409)
		case "browser already registered":
			http.Error(w, "This browser is already registered", 409)
		default:
			log.Printf("register error: %v", err)
			http.Error(w, "server error", 500)
		}
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"username": req.Username})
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
		if sub.Username == username {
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
		return tx.Bucket(bucketSubs).ForEach(func(k, v []byte) error {
			var sub subRecord
			if err := json.Unmarshal(v, &sub); err != nil || sub.Username != username {
				return nil
			}
			browsers = append(browsers, browserInfo{
				Token:     string(k),
				Label:     sub.Label,
				CreatedAt: sub.CreatedAt,
				IsCurrent: string(k) == currentSubToken,
			})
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

func handleListEndpoints(w http.ResponseWriter, r *http.Request) {
	username := r.PathValue("username")
	if authBrowser(w, r, username) == "" {
		return
	}

	var endpoints []endpointInfo
	db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketSendEndps).ForEach(func(k, v []byte) error {
			var ep sendEndpRecord
			if err := json.Unmarshal(v, &ep); err != nil || ep.Username != username {
				return nil
			}
			token := string(k)
			browserTokens := ep.BrowserTokens
			if browserTokens == nil {
				browserTokens = []string{}
			}
			endpoints = append(endpoints, endpointInfo{
				Token:         token,
				Name:          ep.Name,
				URL:           fmt.Sprintf("%s://%s/api/send/%s", scheme(r), r.Host, token),
				BrowserTokens: browserTokens,
				CreatedAt:     ep.CreatedAt,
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
	}
	epData, _ := json.Marshal(ep)

	if err := db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketSendEndps).Put([]byte(endpToken), epData)
	}); err != nil {
		http.Error(w, "server error", 500)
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

// --- Send handler ---

func handleSend(w http.ResponseWriter, r *http.Request) {
	endpToken := r.PathValue("endpointToken")

	var ep sendEndpRecord
	err := db.View(func(tx *bolt.Tx) error {
		data := tx.Bucket(bucketSendEndps).Get([]byte(endpToken))
		if data == nil {
			return fmt.Errorf("not found")
		}
		return json.Unmarshal(data, &ep)
	})
	if err != nil {
		http.Error(w, "endpoint not found", 404)
		return
	}

	var req notifyRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Title == "" {
		if req.Title == "" {
			req.Title = "Notification"
		}
	}
	payload, _ := json.Marshal(req)

	type sendResult struct {
		token string
		sent  bool
		gone  bool // 410/404 — subscription should be removed from endpoint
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
				ch <- sendResult{subTok, false, false}
				return
			}

			resp, err := webpush.SendNotification(payload, &sub.Sub, &webpush.Options{
				VAPIDPublicKey:  vapidPub,
				VAPIDPrivateKey: vapidPriv,
				TTL:             30,
				Urgency:         webpush.UrgencyNormal,
			})
			if err != nil {
				log.Printf("push send error for %s: %v", subTok, err)
				ch <- sendResult{subTok, false, false}
				return
			}
			defer resp.Body.Close()

			if resp.StatusCode == 410 || resp.StatusCode == 404 {
				db.Update(func(tx *bolt.Tx) error {
					subData := tx.Bucket(bucketSubs).Get([]byte(subTok))
					if subData != nil {
						var s subRecord
						if json.Unmarshal(subData, &s) == nil {
							tx.Bucket(bucketEndpIdx).Delete([]byte(s.Sub.Endpoint))
						}
					}
					return tx.Bucket(bucketSubs).Delete([]byte(subTok))
				})
				ch <- sendResult{subTok, false, true}
				return
			}
			ch <- sendResult{subTok, resp.StatusCode < 400, false}
		}(tok)
	}

	wg.Wait()
	close(ch)

	sent, failed := 0, 0
	var goneTokens []string
	for sr := range ch {
		if sr.sent {
			sent++
		} else {
			failed++
			if sr.gone {
				goneTokens = append(goneTokens, sr.token)
			}
		}
	}

	if len(goneTokens) > 0 {
		goneSet := make(map[string]bool, len(goneTokens))
		for _, t := range goneTokens {
			goneSet[t] = true
		}
		db.Update(func(tx *bolt.Tx) error {
			epData := tx.Bucket(bucketSendEndps).Get([]byte(endpToken))
			if epData == nil {
				return nil
			}
			var ep2 sendEndpRecord
			if err := json.Unmarshal(epData, &ep2); err != nil {
				return nil
			}
			newTokens := make([]string, 0, len(ep2.BrowserTokens))
			for _, t := range ep2.BrowserTokens {
				if !goneSet[t] {
					newTokens = append(newTokens, t)
				}
			}
			ep2.BrowserTokens = newTokens
			updated, _ := json.Marshal(ep2)
			return tx.Bucket(bucketSendEndps).Put([]byte(endpToken), updated)
		})
	}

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

func generatePairCode() (string, error) {
	n, err := rand.Int(rand.Reader, big.NewInt(1000000))
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%06d", n.Int64()), nil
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
