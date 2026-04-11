package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"strings"

	bolt "go.etcd.io/bbolt"
)

// --- Helpers ---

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
	"admin":         {},
	"administrator": {},
	"root":          {},
	"superuser":     {},
	"support":       {},
	"help":          {},
	"system":        {},
	"moderator":     {},
	"mod":           {},
	"staff":         {},
	"official":      {},
	"security":      {},
	"webmaster":     {},
	"postmaster":    {},
	"hostmaster":    {},
	"info":          {},
	"contact":       {},
	"noreply":       {},
	"no-reply":      {},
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
