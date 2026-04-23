package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"

	webpush "github.com/SherClockHolmes/webpush-go"
	bolt "go.etcd.io/bbolt"
)

// --- VAPID / profile page handlers ---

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
		"Username":            username,
		"GuestSignupsEnabled": !rec.GuestSignupsDisabled,
		"AdminMode":           isAdminImpersonating(r, username),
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
	if req.Username != "" && !validUsername(req.Username) {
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
	username := req.Username
	err = db.Update(func(tx *bolt.Tx) error {
		if username == "" {
			name, err := generateRandomUsername(tx)
			if err != nil {
				return err
			}
			username = name
		} else if tx.Bucket(bucketHomes).Get([]byte(username)) != nil {
			return fmt.Errorf("username taken")
		}
		homeData, _ := json.Marshal(homeRecord{
			CreatedAt:       now,
			VAPIDPublicKey:  pubKey,
			VAPIDPrivateKey: privKey,
			SetupToken:      setupToken,
		})
		return tx.Bucket(bucketHomes).Put([]byte(username), homeData)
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
		"username":   username,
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
	endpToken, err := generateToken()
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
		if err := tx.Bucket(bucketEndpIdx).Put([]byte(req.Subscription.Endpoint), []byte(subToken)); err != nil {
			return err
		}

		epData, _ := json.Marshal(sendEndpRecord{
			Name:          "New Endpoint",
			Username:      username,
			BrowserTokens: []string{subToken},
			CreatedAt:     now,
			Config: EndpointConfig{
				Msg: FieldConfig{Override: true, Value: "Hello World"},
			},
		})
		return tx.Bucket(bucketSendEndps).Put([]byte(endpToken), epData)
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
	if isAdminImpersonating(r, username) {
		if tok := findFirstOwnerSubToken(username); tok != "" {
			return tok
		}
	}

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

// --- Pairing ---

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
