package main

import (
	"crypto/rand"
	"embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	webpush "github.com/SherClockHolmes/webpush-go"
	bolt "go.etcd.io/bbolt"
)

//go:embed static
var staticFiles embed.FS

var (
	db        *bolt.DB
	vapidPriv string
	vapidPub  string
)

var (
	bucketSubs  = []byte("subscriptions")
	bucketVapid = []byte("vapid")
)

type storedEntry struct {
	Sub       webpush.Subscription `json:"sub"`
	CreatedAt time.Time            `json:"created_at"`
}

type notifyRequest struct {
	Title string `json:"title"`
	Body  string `json:"body"`
	Icon  string `json:"icon,omitempty"`
	URL   string `json:"url,omitempty"`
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

	var err error
	db, err = bolt.Open(dbPath, 0600, nil)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	// Init buckets and VAPID keys
	err = db.Update(func(tx *bolt.Tx) error {
		if _, err := tx.CreateBucketIfNotExists(bucketSubs); err != nil {
			return err
		}
		b, err := tx.CreateBucketIfNotExists(bucketVapid)
		if err != nil {
			return err
		}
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
	mux.HandleFunc("POST /api/register", handleRegister)
	mux.HandleFunc("POST /api/send/{token}", handleSend)

	log.Printf("Listening on :%s", port)
	log.Fatal(http.ListenAndServe(":"+port, mux))
}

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

func handleRegister(w http.ResponseWriter, r *http.Request) {
	var sub webpush.Subscription
	if err := json.NewDecoder(r.Body).Decode(&sub); err != nil {
		http.Error(w, "invalid JSON", 400)
		return
	}
	if sub.Endpoint == "" {
		http.Error(w, "missing endpoint", 400)
		return
	}

	token, err := generateToken()
	if err != nil {
		http.Error(w, "server error", 500)
		return
	}

	entry := storedEntry{Sub: sub, CreatedAt: time.Now()}
	data, _ := json.Marshal(entry)

	err = db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketSubs).Put([]byte(token), data)
	})
	if err != nil {
		http.Error(w, "server error", 500)
		return
	}

	sendURL := fmt.Sprintf("%s://%s/api/send/%s", scheme(r), r.Host, token)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{
		"token":    token,
		"send_url": sendURL,
	})
}

func handleSend(w http.ResponseWriter, r *http.Request) {
	token := r.PathValue("token")

	var entry storedEntry
	err := db.View(func(tx *bolt.Tx) error {
		data := tx.Bucket(bucketSubs).Get([]byte(token))
		if data == nil {
			return fmt.Errorf("not found")
		}
		return json.Unmarshal(data, &entry)
	})
	if err != nil {
		http.Error(w, "token not found", 404)
		return
	}

	var req notifyRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Title == "" {
		if req.Title == "" {
			req.Title = "Notification"
		}
	}

	payload, _ := json.Marshal(req)

	resp, err := webpush.SendNotification(payload, &entry.Sub, &webpush.Options{
		VAPIDPublicKey:  vapidPub,
		VAPIDPrivateKey: vapidPriv,
		TTL:             30,
		Urgency:         webpush.UrgencyNormal,
	})
	if err != nil {
		log.Printf("push send error: %v", err)
		http.Error(w, "failed to send notification", 500)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode == 410 || resp.StatusCode == 404 {
		// Subscription expired or gone — remove it
		db.Update(func(tx *bolt.Tx) error { //nolint
			return tx.Bucket(bucketSubs).Delete([]byte(token))
		})
		http.Error(w, "subscription expired", 410)
		return
	}
	if resp.StatusCode >= 400 {
		log.Printf("push service returned %d", resp.StatusCode)
		http.Error(w, fmt.Sprintf("push service error: %d", resp.StatusCode), 502)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "sent"})
}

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
