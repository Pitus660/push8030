package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"

	webpush "github.com/SherClockHolmes/webpush-go"
	bolt "go.etcd.io/bbolt"
)

// --- Browser management handlers ---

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

// --- Guest subscribe handlers ---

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

// --- Settings handlers ---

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
