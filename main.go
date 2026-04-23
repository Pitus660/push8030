package main

import (
	"embed"
	"encoding/json"
	"html/template"
	"log"
	"net/http"
	"os"
	"time"

	webpush "github.com/SherClockHolmes/webpush-go"
	bolt "go.etcd.io/bbolt"
)

//go:embed static
var staticFiles embed.FS

const Version = "0.1.0"

var (
	db               *bolt.DB
	vapidPriv        string
	vapidPub         string
	indexTmpl        *template.Template
	profileTmpl      *template.Template
	formTmpl         *template.Template
	adminTmpl        *template.Template
	adminSlug        string
	adminPassword    string
	sendNotification = webpush.SendNotification
)

var (
	bucketHomes         = []byte("homes")
	bucketSubs          = []byte("subs")
	bucketEndpIdx       = []byte("endpoints_index")
	bucketSendEndps     = []byte("send_endpoints")
	bucketPaircodes     = []byte("paircodes")
	bucketVapid         = []byte("vapid")
	bucketFormTokens    = []byte("form_tokens")    // formToken → endpointToken
	bucketEndpEvents    = []byte("endp_events")    // endpoint invocation timestamps
	bucketBrowserEvents = []byte("browser_events") // browser push timestamps
	bucketFormEvents    = []byte("form_events")    // web form submission timestamps
)

// --- Resource caps ---

const (
	maxBrowsersPerProfile  = 30
	maxEndpointsPerProfile = 5
	maxFormsPerProfile     = 5
)

func initTemplates() error {
	indexData, err := staticFiles.ReadFile("static/index.html")
	if err != nil {
		return err
	}
	indexTmpl = template.Must(template.New("index").Parse(string(indexData)))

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

	adminData, err := staticFiles.ReadFile("static/admin.html")
	if err != nil {
		return err
	}
	adminTmpl = template.Must(template.New("admin").Parse(string(adminData)))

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

	if adminSlug != "" && adminPassword != "" {
		s := "/" + adminSlug
		mux.HandleFunc("GET "+s, handleAdminPage)
		mux.HandleFunc("POST "+s+"/login", handleAdminLogin)
		mux.HandleFunc("POST "+s+"/logout", handleAdminLogout)
		mux.HandleFunc("POST "+s+"/impersonate", handleAdminImpersonate)
		mux.HandleFunc("GET "+s+"/stop-impersonate", handleAdminStopImpersonate)
		mux.HandleFunc("POST "+s+"/delete-profile", handleAdminDeleteProfile)
	}

	mux.HandleFunc("GET /{username}", handleProfilePage)
	mux.HandleFunc("GET /{username}/{formToken}", handleFormPage)

	mux.HandleFunc("GET /api/form/{username}/{formToken}", handleGetFormConfig)
	mux.HandleFunc("POST /api/form/{username}/{formToken}/send", handleFormSend)

	mux.HandleFunc("PATCH /api/profile/{username}", handleRenameProfile)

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
	mux.HandleFunc("POST /api/profile/{username}/forms", handleCreateForm)
	mux.HandleFunc("PATCH /api/profile/{username}/endpoints/{endpointToken}", handleUpdateEndpoint)
	mux.HandleFunc("PUT /api/profile/{username}/endpoints/{endpointToken}/config", handleUpdateEndpointConfig)
	mux.HandleFunc("PATCH /api/profile/{username}/endpoints/{endpointToken}/form", handleUpdateFormToken)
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
	adminSlug = os.Getenv("PUSH8030_ADMIN_SLUG")
	adminPassword = os.Getenv("PUSH8030_ADMIN_PASSWORD")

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
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	indexTmpl.Execute(w, map[string]string{"Version": Version})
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
