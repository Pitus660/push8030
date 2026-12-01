package main

import (
	"crypto/tls"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// --- validUsername ---

func TestValidUsername(t *testing.T) {
	t.Parallel()
	valid := []string{
		"ab",
		"alice",
		"Bob",
		"user-1",
		"user_2",
		"AB",
		strings.Repeat("a", 32),
	}
	for _, u := range valid {
		u := u
		t.Run("valid/"+u, func(t *testing.T) {
			t.Parallel()
			if !validUsername(u) {
				t.Errorf("validUsername(%q) = false, want true", u)
			}
		})
	}

	invalid := []string{
		"",
		"a",
		strings.Repeat("a", 33),
		"user name",
		"user@name",
		"user.name",
		"user!",
	}
	for _, u := range invalid {
		u := u
		t.Run("invalid/"+fmt.Sprintf("%q", u), func(t *testing.T) {
			t.Parallel()
			if validUsername(u) {
				t.Errorf("validUsername(%q) = true, want false", u)
			}
		})
	}
}

// --- labelFromUA ---

func TestLabelFromUA(t *testing.T) {
	t.Parallel()
	cases := []struct {
		ua   string
		want string
	}{
		{
			"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
			"Chrome on Windows",
		},
		{
			"Mozilla/5.0 (X11; Linux x86_64; rv:109.0) Gecko/20100101 Firefox/117.0",
			"Firefox on Linux",
		},
		{
			"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Safari/605.1.15",
			"Safari on macOS",
		},
		{
			"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36 Edg/120.0.0.0",
			"Edge on Windows",
		},
		{
			"Mozilla/5.0 (Linux; Android 13; Pixel 7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36",
			"Chrome on Android",
		},
		{
			"Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Mobile/15E148 Safari/604.1",
			"Safari on iOS",
		},
		{
			"Mozilla/5.0 (iPad; CPU OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Mobile/15E148 Safari/604.1",
			"Safari on iOS",
		},
		{
			"SomeUnknownBot/1.0",
			"Browser",
		},
		{
			"",
			"Browser",
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.want, func(t *testing.T) {
			t.Parallel()
			if got := labelFromUA(tc.ua); got != tc.want {
				t.Errorf("labelFromUA(%q) = %q, want %q", tc.ua, got, tc.want)
			}
		})
	}
}

// --- resolveField ---

func TestResolveField(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name      string
		callerVal string
		cfg       FieldConfig
		want      string
	}{
		{
			name:      "preset fixed, no caller",
			callerVal: "",
			cfg:       FieldConfig{Value: "fixed", Override: false},
			want:      "fixed",
		},
		{
			name:      "preset fixed, caller blocked",
			callerVal: "caller",
			cfg:       FieldConfig{Value: "fixed", Override: false},
			want:      "fixed",
		},
		{
			name:      "preset with override, caller empty falls back",
			callerVal: "",
			cfg:       FieldConfig{Value: "default", Override: true},
			want:      "default",
		},
		{
			name:      "preset with override, caller wins",
			callerVal: "caller",
			cfg:       FieldConfig{Value: "default", Override: true},
			want:      "caller",
		},
		{
			name:      "no preset, override off, caller ignored",
			callerVal: "caller",
			cfg:       FieldConfig{Value: "", Override: false},
			want:      "",
		},
		{
			name:      "no preset, override on, caller used",
			callerVal: "caller",
			cfg:       FieldConfig{Value: "", Override: true},
			want:      "caller",
		},
		{
			name:      "no preset, override on, caller empty",
			callerVal: "",
			cfg:       FieldConfig{Value: "", Override: true},
			want:      "",
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := resolveField(tc.callerVal, tc.cfg); got != tc.want {
				t.Errorf("resolveField(%q, %+v) = %q, want %q", tc.callerVal, tc.cfg, got, tc.want)
			}
		})
	}
}

// --- applyConfigDefaults ---

func TestApplyConfigDefaults(t *testing.T) {
	t.Parallel()

	t.Run("zero config sets msg override", func(t *testing.T) {
		t.Parallel()
		cfg := EndpointConfig{}
		applyConfigDefaults(&cfg)
		if !cfg.Msg.Override {
			t.Error("expected Msg.Override=true after applyConfigDefaults on zero config")
		}
	})

	t.Run("non-zero config unchanged", func(t *testing.T) {
		t.Parallel()
		cfg := EndpointConfig{Msg: FieldConfig{Value: "hello"}}
		applyConfigDefaults(&cfg)
		if cfg.Msg.Override {
			t.Error("expected Msg.Override=false for non-zero config")
		}
		if cfg.Msg.Value != "hello" {
			t.Error("expected Msg.Value to remain 'hello'")
		}
	})
}

// --- scheme ---

func TestScheme(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		header string
		useTLS bool
		want   string
	}{
		{"X-Forwarded-Proto https", "https", false, "https"},
		{"X-Forwarded-Proto http", "http", false, "http"},
		{"TLS only", "", true, "https"},
		{"neither", "", false, "http"},
		{"X-Forwarded-Proto overrides TLS", "http", true, "http"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := httptest.NewRequest("GET", "/", nil)
			if tc.header != "" {
				r.Header.Set("X-Forwarded-Proto", tc.header)
			}
			if tc.useTLS {
				r.TLS = &tls.ConnectionState{}
			}
			if got := scheme(r); got != tc.want {
				t.Errorf("scheme() = %q, want %q", got, tc.want)
			}
		})
	}
}

// --- generateToken ---

func TestGenerateToken(t *testing.T) {
	t.Parallel()

	t.Run("format is 32-char hex", func(t *testing.T) {
		t.Parallel()
		tok, err := generateToken()
		if err != nil {
			t.Fatalf("generateToken() error: %v", err)
		}
		if len(tok) != 32 {
			t.Errorf("len(token) = %d, want 32", len(tok))
		}
		for _, c := range tok {
			if !strings.ContainsRune("0123456789abcdef", c) {
				t.Errorf("token contains non-hex char %q", c)
				break
			}
		}
	})

	t.Run("two calls differ", func(t *testing.T) {
		t.Parallel()
		a, _ := generateToken()
		b, _ := generateToken()
		if a == b {
			t.Error("generateToken() returned identical values on successive calls")
		}
	})
}

// --- generatePairCode ---

func TestGeneratePairCode(t *testing.T) {
	t.Parallel()

	t.Run("format is 6 digits", func(t *testing.T) {
		t.Parallel()
		code, err := generatePairCode()
		if err != nil {
			t.Fatalf("generatePairCode() error: %v", err)
		}
		if len(code) != 6 {
			t.Errorf("len(code) = %d, want 6", len(code))
		}
		for _, c := range code {
			if c < '0' || c > '9' {
				t.Errorf("code contains non-digit char %q", c)
				break
			}
		}
	})

	t.Run("100 calls produce no duplicates", func(t *testing.T) {
		t.Parallel()
		seen := make(map[string]bool, 100)
		for i := 0; i < 100; i++ {
			code, err := generatePairCode()
			if err != nil {
				t.Fatalf("generatePairCode() error: %v", err)
			}
			if seen[code] {
				t.Errorf("duplicate code %q at iteration %d", code, i)
			}
			seen[code] = true
		}
	})
}

// --- parseIncomingFields ---

func TestParseIncomingFields_JSON(t *testing.T) {
	t.Parallel()

	t.Run("known fields extracted", func(t *testing.T) {
		t.Parallel()
		r := httptest.NewRequest("POST", "/", strings.NewReader(`{"msg":"hello","title":"t","ttl":"60"}`))
		fields := parseIncomingFields(r, RequestFormatJSON)
		if fields["msg"] != "hello" {
			t.Errorf("msg = %q, want hello", fields["msg"])
		}
		if fields["title"] != "t" {
			t.Errorf("title = %q, want t", fields["title"])
		}
		if fields["ttl"] != "60" {
			t.Errorf("ttl = %q, want 60", fields["ttl"])
		}
	})

	t.Run("body alias maps to msg", func(t *testing.T) {
		t.Parallel()
		r := httptest.NewRequest("POST", "/", strings.NewReader(`{"body":"hello"}`))
		fields := parseIncomingFields(r, RequestFormatJSON)
		if fields["msg"] != "hello" {
			t.Errorf("msg = %q, want hello (via body alias)", fields["msg"])
		}
	})

	t.Run("msg wins over body alias", func(t *testing.T) {
		t.Parallel()
		r := httptest.NewRequest("POST", "/", strings.NewReader(`{"msg":"winner","body":"loser"}`))
		fields := parseIncomingFields(r, RequestFormatJSON)
		if fields["msg"] != "winner" {
			t.Errorf("msg = %q, want winner", fields["msg"])
		}
	})

	t.Run("empty body returns empty map", func(t *testing.T) {
		t.Parallel()
		r := httptest.NewRequest("POST", "/", strings.NewReader(`{}`))
		fields := parseIncomingFields(r, RequestFormatJSON)
		if len(fields) != 0 {
			t.Errorf("expected empty map, got %v", fields)
		}
	})

	t.Run("default (empty) format treated as JSON", func(t *testing.T) {
		t.Parallel()
		r := httptest.NewRequest("POST", "/", strings.NewReader(`{"msg":"hi"}`))
		fields := parseIncomingFields(r, "")
		if fields["msg"] != "hi" {
			t.Errorf("msg = %q, want hi", fields["msg"])
		}
	})
}

func TestParseIncomingFields_Form(t *testing.T) {
	t.Parallel()

	t.Run("form fields extracted", func(t *testing.T) {
		t.Parallel()
		r := httptest.NewRequest("POST", "/", strings.NewReader("msg=hello&title=t"))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		fields := parseIncomingFields(r, RequestFormatForm)
		if fields["msg"] != "hello" {
			t.Errorf("msg = %q, want hello", fields["msg"])
		}
		if fields["title"] != "t" {
			t.Errorf("title = %q, want t", fields["title"])
		}
	})

	t.Run("unknown form keys ignored", func(t *testing.T) {
		t.Parallel()
		r := httptest.NewRequest("POST", "/", strings.NewReader("msg=hello&unknown=ignored"))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		fields := parseIncomingFields(r, RequestFormatForm)
		if _, ok := fields["unknown"]; ok {
			t.Error("unknown key should not appear in fields")
		}
	})
}

func TestParseIncomingFields_Headers(t *testing.T) {
	t.Parallel()

	t.Run("all 9 headers extracted", func(t *testing.T) {
		t.Parallel()
		r := httptest.NewRequest("POST", "/", nil)
		r.Header.Set("X-Msg", "hello")
		r.Header.Set("X-Title", "title")
		r.Header.Set("X-Ttl", "3600")
		r.Header.Set("X-Urgency", "high")
		r.Header.Set("X-Topic", "topic1")
		r.Header.Set("X-Icon", "https://example.com/icon.png")
		r.Header.Set("X-Image", "https://example.com/image.jpg")
		r.Header.Set("X-Url", "https://example.com")
		r.Header.Set("X-Tag", "mytag")
		fields := parseIncomingFields(r, RequestFormatHeaders)
		want := map[string]string{
			"msg": "hello", "title": "title", "ttl": "3600",
			"urgency": "high", "topic": "topic1",
			"icon": "https://example.com/icon.png", "image": "https://example.com/image.jpg", "url": "https://example.com", "tag": "mytag",
		}
		for k, v := range want {
			if fields[k] != v {
				t.Errorf("fields[%q] = %q, want %q", k, fields[k], v)
			}
		}
	})

	t.Run("missing headers absent from map", func(t *testing.T) {
		t.Parallel()
		r := httptest.NewRequest("POST", "/", nil)
		r.Header.Set("X-Msg", "hello")
		fields := parseIncomingFields(r, RequestFormatHeaders)
		if _, ok := fields["title"]; ok {
			t.Error("title should be absent when X-Title header not set")
		}
	})
}

// --- rateLimiter ---

func TestRateLimiter(t *testing.T) {
	t.Parallel()

	t.Run("allows requests within limit", func(t *testing.T) {
		t.Parallel()
		rl := &rateLimiter{windows: make(map[string][]time.Time)}
		limits := []rateLimit{{3, time.Minute}}
		for i := 0; i < 3; i++ {
			if !rl.allow("key", limits) {
				t.Errorf("request %d should be allowed", i+1)
			}
		}
	})

	t.Run("blocks when limit reached", func(t *testing.T) {
		t.Parallel()
		rl := &rateLimiter{windows: make(map[string][]time.Time)}
		limits := []rateLimit{{3, time.Minute}}
		for i := 0; i < 3; i++ {
			rl.allow("key", limits)
		}
		if rl.allow("key", limits) {
			t.Error("4th request should be blocked after limit of 3")
		}
	})

	t.Run("different keys are independent", func(t *testing.T) {
		t.Parallel()
		rl := &rateLimiter{windows: make(map[string][]time.Time)}
		limits := []rateLimit{{1, time.Minute}}
		rl.allow("key1", limits)
		if !rl.allow("key2", limits) {
			t.Error("key2 should be independent from key1")
		}
	})

	t.Run("entries outside window not counted", func(t *testing.T) {
		t.Parallel()
		rl := &rateLimiter{windows: make(map[string][]time.Time)}
		limits := []rateLimit{{2, time.Second}}
		// Inject two timestamps already outside the 1-second window
		old := time.Now().Add(-2 * time.Second)
		rl.mu.Lock()
		rl.windows["key"] = []time.Time{old, old}
		rl.mu.Unlock()
		if !rl.allow("key", limits) {
			t.Error("first request after window expiry should be allowed")
		}
		if !rl.allow("key", limits) {
			t.Error("second request after window expiry should be allowed")
		}
	})

	t.Run("tighter window enforced even when longer window is not full", func(t *testing.T) {
		t.Parallel()
		rl := &rateLimiter{windows: make(map[string][]time.Time)}
		limits := []rateLimit{
			{10, time.Hour},  // generous hourly limit
			{2, time.Second}, // tight per-second limit
		}
		rl.allow("key", limits)
		rl.allow("key", limits)
		// Per-second limit exhausted even though hourly is far from full
		if rl.allow("key", limits) {
			t.Error("third request should be blocked by per-second limit")
		}
	})
}

func TestRateLimiter_Cleanup(t *testing.T) {
	t.Parallel()
	rl := &rateLimiter{windows: make(map[string][]time.Time)}
	rl.mu.Lock()
	rl.windows["stale"] = []time.Time{time.Now().Add(-26 * time.Hour)}
	rl.windows["fresh"] = []time.Time{time.Now()}
	rl.mu.Unlock()

	rl.cleanup()

	rl.mu.Lock()
	_, hasStale := rl.windows["stale"]
	_, hasFresh := rl.windows["fresh"]
	rl.mu.Unlock()

	if hasStale {
		t.Error("stale key should be removed by cleanup")
	}
	if !hasFresh {
		t.Error("fresh key should be retained by cleanup")
	}
}

// --- clientIP ---

func TestClientIP(t *testing.T) {
	t.Parallel()

	t.Run("first IP from X-Forwarded-For chain", func(t *testing.T) {
		t.Parallel()
		r := httptest.NewRequest("GET", "/", nil)
		r.Header.Set("X-Forwarded-For", "1.2.3.4, 5.6.7.8, 9.10.11.12")
		if got := clientIP(r); got != "1.2.3.4" {
			t.Errorf("clientIP = %q, want 1.2.3.4", got)
		}
	})

	t.Run("single X-Forwarded-For value", func(t *testing.T) {
		t.Parallel()
		r := httptest.NewRequest("GET", "/", nil)
		r.Header.Set("X-Forwarded-For", "1.2.3.4")
		if got := clientIP(r); got != "1.2.3.4" {
			t.Errorf("clientIP = %q, want 1.2.3.4", got)
		}
	})

	t.Run("falls back to RemoteAddr", func(t *testing.T) {
		t.Parallel()
		r := httptest.NewRequest("GET", "/", nil)
		r.RemoteAddr = "10.0.0.1:12345"
		if got := clientIP(r); got != "10.0.0.1" {
			t.Errorf("clientIP = %q, want 10.0.0.1", got)
		}
	})

	t.Run("X-Forwarded-For takes precedence over RemoteAddr", func(t *testing.T) {
		t.Parallel()
		r := httptest.NewRequest("GET", "/", nil)
		r.RemoteAddr = "127.0.0.1:9999"
		r.Header.Set("X-Forwarded-For", "203.0.113.5")
		if got := clientIP(r); got != "203.0.113.5" {
			t.Errorf("clientIP = %q, want 203.0.113.5", got)
		}
	})
}
