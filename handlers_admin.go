package main

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sort"
	"time"

	bolt "go.etcd.io/bbolt"
)

const adminSalt = "webnotify-admin-v1"

func adminCookieValue() string {
	h := sha256.Sum256([]byte(adminPassword + adminSalt))
	return hex.EncodeToString(h[:])
}

func isAdminSession(r *http.Request) bool {
	c, err := r.Cookie("admin_session")
	if err != nil {
		return false
	}
	expected := adminCookieValue()
	return subtle.ConstantTimeCompare([]byte(c.Value), []byte(expected)) == 1
}

func isAdminImpersonating(r *http.Request, username string) bool {
	if !isAdminSession(r) {
		return false
	}
	c, err := r.Cookie("impersonate_user")
	if err != nil {
		return false
	}
	return c.Value == username
}

func findFirstOwnerSubToken(username string) string {
	var subToken string
	db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketSubs).ForEach(func(k, v []byte) error {
			if subToken != "" {
				return nil
			}
			var sub subRecord
			if err := json.Unmarshal(v, &sub); err != nil {
				return nil
			}
			if sub.Username == username && !sub.IsGuest {
				subToken = string(k)
			}
			return nil
		})
	})
	return subToken
}

type adminProfileStats struct {
	Username      string
	CreatedAt     time.Time
	OwnerBrowsers int64
	Guests        int64
	TotalPushes   int64
	Endpoints     int64
	TotalSends    int64
}

func gatherAdminStats() []adminProfileStats {
	statsMap := make(map[string]*adminProfileStats)

	db.View(func(tx *bolt.Tx) error {
		tx.Bucket(bucketHomes).ForEach(func(k, v []byte) error {
			var rec homeRecord
			json.Unmarshal(v, &rec)
			username := string(k)
			statsMap[username] = &adminProfileStats{
				Username:  username,
				CreatedAt: rec.CreatedAt,
			}
			return nil
		})

		tx.Bucket(bucketSubs).ForEach(func(k, v []byte) error {
			var sub subRecord
			if err := json.Unmarshal(v, &sub); err != nil {
				return nil
			}
			s, ok := statsMap[sub.Username]
			if !ok {
				return nil
			}
			if sub.IsGuest {
				s.Guests++
			} else {
				s.OwnerBrowsers++
				s.TotalPushes += sub.PushCount
			}
			return nil
		})

		tx.Bucket(bucketSendEndps).ForEach(func(k, v []byte) error {
			var ep sendEndpRecord
			if err := json.Unmarshal(v, &ep); err != nil {
				return nil
			}
			s, ok := statsMap[ep.Username]
			if !ok {
				return nil
			}
			s.Endpoints++
			s.TotalSends += ep.SendCount + ep.FormCount
			return nil
		})

		return nil
	})

	result := make([]adminProfileStats, 0, len(statsMap))
	for _, s := range statsMap {
		result = append(result, *s)
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].CreatedAt.After(result[j].CreatedAt)
	})
	return result
}

func handleAdminPage(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if !isAdminSession(r) {
		adminTmpl.Execute(w, map[string]any{"Authed": false})
		return
	}
	adminTmpl.Execute(w, map[string]any{
		"Authed":   true,
		"Profiles": gatherAdminStats(),
	})
}

func handleAdminLogin(w http.ResponseWriter, r *http.Request) {
	passphrase := r.FormValue("passphrase")
	if subtle.ConstantTimeCompare([]byte(passphrase), []byte(adminPassword)) != 1 {
		http.Error(w, "wrong passphrase", 403)
		return
	}
	http.SetCookie(w, &http.Cookie{
		Name:     "admin_session",
		Value:    adminCookieValue(),
		Path:     "/",
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
	})
	http.Redirect(w, r, "/"+adminSlug, http.StatusSeeOther)
}

func handleAdminLogout(w http.ResponseWriter, r *http.Request) {
	for _, name := range []string{"admin_session", "impersonate_user"} {
		http.SetCookie(w, &http.Cookie{
			Name:     name,
			Value:    "",
			Path:     "/",
			MaxAge:   -1,
			HttpOnly: true,
		})
	}
	http.Redirect(w, r, "/"+adminSlug, http.StatusSeeOther)
}

func handleAdminImpersonate(w http.ResponseWriter, r *http.Request) {
	if !isAdminSession(r) {
		http.Error(w, "forbidden", 403)
		return
	}
	username := r.FormValue("username")
	if username == "" {
		http.Error(w, "missing username", 400)
		return
	}
	var exists bool
	db.View(func(tx *bolt.Tx) error {
		exists = tx.Bucket(bucketHomes).Get([]byte(username)) != nil
		return nil
	})
	if !exists {
		http.Error(w, "user not found", 404)
		return
	}
	http.SetCookie(w, &http.Cookie{
		Name:     "impersonate_user",
		Value:    username,
		Path:     "/",
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
	})
	http.Redirect(w, r, "/"+username, http.StatusSeeOther)
}

func handleAdminDeleteProfile(w http.ResponseWriter, r *http.Request) {
	if !isAdminSession(r) {
		http.Error(w, "forbidden", 403)
		return
	}
	username := r.FormValue("username")
	if username == "" {
		http.Error(w, "missing username", 400)
		return
	}
	err := db.Update(func(tx *bolt.Tx) error {
		if tx.Bucket(bucketHomes).Get([]byte(username)) == nil {
			return fmt.Errorf("not found")
		}
		return deleteProfileTx(tx, username)
	})
	if err != nil {
		if err.Error() == "not found" {
			http.Error(w, "user not found", 404)
			return
		}
		log.Printf("admin delete profile error: %v", err)
		http.Error(w, "server error", 500)
		return
	}
	http.Redirect(w, r, "/"+adminSlug, http.StatusSeeOther)
}

func handleAdminStopImpersonate(w http.ResponseWriter, r *http.Request) {
	http.SetCookie(w, &http.Cookie{
		Name:     "impersonate_user",
		Value:    "",
		Path:     "/",
		MaxAge:   -1,
		HttpOnly: true,
	})
	http.Redirect(w, r, "/"+adminSlug, http.StatusSeeOther)
}
