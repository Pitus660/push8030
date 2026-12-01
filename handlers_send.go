package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"sync"
	"time"

	webpush "github.com/SherClockHolmes/webpush-go"
	bolt "go.etcd.io/bbolt"
)

// --- Web form handlers ---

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
	for _, key := range []string{"msg", "title", "ttl", "urgency", "topic", "icon", "image", "url", "tag"} {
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
		"image":   resolveField(caller["image"], ep.Config.Image),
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
				title = ep.Name
			}
			payload, _ := json.Marshal(map[string]any{
				"title": title,
				"body":  resolved["msg"],
				"icon":  resolved["icon"],
				"image": resolved["image"],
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
	var pushStatuses []int
	for sr := range ch {
		if sr.sent {
			sent++
		} else {
			failed++
		}
		if sr.statusCode != 0 {
			pushStatuses = append(pushStatuses, sr.statusCode)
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
	json.NewEncoder(w).Encode(map[string]interface{}{
		"sent":     sent,
		"failed":   failed,
		"statuses": pushStatuses,
	})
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
		for _, key := range []string{"msg", "title", "ttl", "urgency", "topic", "icon", "image", "url", "tag"} {
			if v := r.FormValue(key); v != "" {
				fields[key] = v
			}
		}
	case RequestFormatHeaders:
		headerMap := map[string]string{
			"msg": "X-Msg", "title": "X-Title", "ttl": "X-Ttl",
			"urgency": "X-Urgency", "topic": "X-Topic", "icon": "X-Icon", "image": "X-Image",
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
		for _, key := range []string{"msg", "title", "ttl", "urgency", "topic", "icon", "image", "url", "tag"} {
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
		"image":   resolveField(caller["image"], ep.Config.Image),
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

			// Title falls back to endpoint name if not provided
			title := resolved["title"]
			if title == "" {
				title = ep.Name
			}

			payload, _ := json.Marshal(map[string]any{
				"title": title,
				"body":  resolved["msg"],
				"icon":  resolved["icon"],
				"image": resolved["image"],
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
