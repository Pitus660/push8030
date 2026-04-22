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
			if json.Unmarshal(v, &rec) == nil && rec.Username == username && rec.FormOnly {
				count++
			}
			return nil
		})
		if count >= maxFormsPerProfile {
			return fmt.Errorf("form limit reached")
		}
		if err := tx.Bucket(bucketFormTokens).Put(formBucketKey(username, formToken), []byte(endpToken)); err != nil {
			return err
		}
		return tx.Bucket(bucketSendEndps).Put([]byte(endpToken), epData)
	}); err != nil {
		switch err.Error() {
		case "form limit reached":
			http.Error(w, fmt.Sprintf("form limit reached: maximum %d forms per profile", maxFormsPerProfile), 409)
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

func handleRenameProfile(w http.ResponseWriter, r *http.Request) {
	oldName := r.PathValue("username")
	if authBrowser(w, r, oldName) == "" {
		return
	}

	var req struct {
		Username string `json:"username"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON", 400)
		return
	}
	newName := req.Username
	if !validUsername(newName) {
		http.Error(w, "invalid username: 2-32 chars, letters/numbers/hyphens/underscores only, and must not be a reserved name", 400)
		return
	}
	if newName == oldName {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{
			"username":    oldName,
			"profile_url": "/" + oldName,
		})
		return
	}

	err := db.Update(func(tx *bolt.Tx) error {
		homes := tx.Bucket(bucketHomes)
		homeData := homes.Get([]byte(oldName))
		if homeData == nil {
			return fmt.Errorf("not found")
		}
		if homes.Get([]byte(newName)) != nil {
			return fmt.Errorf("username taken")
		}

		if err := homes.Put([]byte(newName), homeData); err != nil {
			return err
		}
		if err := homes.Delete([]byte(oldName)); err != nil {
			return err
		}

		subs := tx.Bucket(bucketSubs)
		var subUpdates [][2][]byte
		subs.ForEach(func(k, v []byte) error { //nolint:errcheck
			var s subRecord
			if json.Unmarshal(v, &s) != nil || s.Username != oldName {
				return nil
			}
			s.Username = newName
			data, err := json.Marshal(s)
			if err != nil {
				return nil
			}
			subUpdates = append(subUpdates, [2][]byte{append([]byte{}, k...), data})
			return nil
		})
		for _, u := range subUpdates {
			if err := subs.Put(u[0], u[1]); err != nil {
				return err
			}
		}

		endps := tx.Bucket(bucketSendEndps)
		var epUpdates [][2][]byte
		var formRekeys [][2][]byte
		endps.ForEach(func(k, v []byte) error { //nolint:errcheck
			var ep sendEndpRecord
			if json.Unmarshal(v, &ep) != nil || ep.Username != oldName {
				return nil
			}
			ep.Username = newName
			data, err := json.Marshal(ep)
			if err != nil {
				return nil
			}
			epUpdates = append(epUpdates, [2][]byte{append([]byte{}, k...), data})
			if ep.FormToken != "" {
				formRekeys = append(formRekeys, [2][]byte{
					formBucketKey(oldName, ep.FormToken),
					formBucketKey(newName, ep.FormToken),
				})
			}
			return nil
		})
		for _, u := range epUpdates {
			if err := endps.Put(u[0], u[1]); err != nil {
				return err
			}
		}
		formTokens := tx.Bucket(bucketFormTokens)
		for _, rk := range formRekeys {
			val := formTokens.Get(rk[0])
			if val == nil {
				continue
			}
			valCopy := append([]byte{}, val...)
			if err := formTokens.Delete(rk[0]); err != nil {
				return err
			}
			if err := formTokens.Put(rk[1], valCopy); err != nil {
				return err
			}
		}

		paircodes := tx.Bucket(bucketPaircodes)
		var pcUpdates [][2][]byte
		paircodes.ForEach(func(k, v []byte) error { //nolint:errcheck
			var pc pairCodeRecord
			if json.Unmarshal(v, &pc) != nil || pc.Username != oldName {
				return nil
			}
			pc.Username = newName
			data, err := json.Marshal(pc)
			if err != nil {
				return nil
			}
			pcUpdates = append(pcUpdates, [2][]byte{append([]byte{}, k...), data})
			return nil
		})
		for _, u := range pcUpdates {
			if err := paircodes.Put(u[0], u[1]); err != nil {
				return err
			}
		}

		return nil
	})

	if err != nil {
		switch err.Error() {
		case "not found":
			http.Error(w, "profile not found", 404)
		case "username taken":
			http.Error(w, "that name is already in use", 409)
		default:
			http.Error(w, "server error", 500)
		}
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{
		"username":    newName,
		"profile_url": "/" + newName,
	})
}
