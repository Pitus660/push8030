package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	bolt "go.etcd.io/bbolt"
)

// --- Endpoint and form CRUD handlers ---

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
			var webhookURL string
			if !ep.FormOnly {
				webhookURL = fmt.Sprintf("%s://%s/api/send/%s", scheme(r), r.Host, token)
			}
			endpoints = append(endpoints, endpointInfo{
				Token:         token,
				Name:          ep.Name,
				URL:           webhookURL,
				FormURL:       formURL,
				FormOnly:      ep.FormOnly,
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

func handleCreateForm(w http.ResponseWriter, r *http.Request) {
	username := r.PathValue("username")
	if authBrowser(w, r, username) == "" {
		return
	}

	endpToken, err := generateToken()
	if err != nil {
		http.Error(w, "server error", 500)
		return
	}
	formToken, err := generateToken()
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
		Name:          "New Form",
		Username:      username,
		BrowserTokens: browserTokens,
		CreatedAt:     now,
		FormOnly:      true,
		FormToken:     formToken,
		Config: EndpointConfig{
			Msg: FieldConfig{Override: true, Value: "Hello World"},
		},
	}
	epData, _ := json.Marshal(ep)

	formURL := fmt.Sprintf("%s://%s/%s/%s", scheme(r), r.Host, username, formToken)

	if err := db.Update(func(tx *bolt.Tx) error {
		count := 0
		tx.Bucket(bucketSendEndps).ForEach(func(_, v []byte) error { //nolint:errcheck
			var rec sendEndpRecord
			if json.Unmarshal(v, &rec) == nil && rec.Username == username {
				count++
			}
			return nil
		})
		if count >= maxEndpointsPerProfile {
			return fmt.Errorf("endpoint limit reached")
		}
		if err := tx.Bucket(bucketFormTokens).Put(formBucketKey(username, formToken), []byte(endpToken)); err != nil {
			return err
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
		FormURL:       formURL,
		FormOnly:      true,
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
