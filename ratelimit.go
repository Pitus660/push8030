package main

import (
	"sync"
	"time"
)

// --- Rate limiting ---

type rateLimit struct {
	count  int
	window time.Duration
}

type rateLimiter struct {
	mu      sync.Mutex
	windows map[string][]time.Time
}

var globalRL = &rateLimiter{windows: make(map[string][]time.Time)}

// allow returns true if the request should be permitted under all given limits,
// recording the current timestamp if so.
func (rl *rateLimiter) allow(key string, limits []rateLimit) bool {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	now := time.Now()
	times := rl.windows[key]

	maxWindow := time.Duration(0)
	for _, l := range limits {
		if l.window > maxWindow {
			maxWindow = l.window
		}
	}
	cutoff := now.Add(-maxWindow)
	start := 0
	for start < len(times) && times[start].Before(cutoff) {
		start++
	}
	times = times[start:]

	for _, l := range limits {
		wCutoff := now.Add(-l.window)
		count := 0
		for _, t := range times {
			if !t.Before(wCutoff) {
				count++
			}
		}
		if count >= l.count {
			rl.windows[key] = times
			return false
		}
	}
	rl.windows[key] = append(times, now)
	return true
}

// cleanup removes stale keys to prevent unbounded memory growth.
func (rl *rateLimiter) cleanup() {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	cutoff := time.Now().Add(-25 * time.Hour)
	for k, times := range rl.windows {
		if len(times) == 0 || times[len(times)-1].Before(cutoff) {
			delete(rl.windows, k)
		}
	}
}

var (
	// Registration, join, and guest subscribe: keyed by client IP.
	limitsRegistration = []rateLimit{
		{3, time.Minute},
		{20, time.Hour},
		{50, 24 * time.Hour},
	}
	// Send endpoint invocations: keyed by endpoint token.
	limitsSend = []rateLimit{
		{10, time.Second},
		{100, time.Minute},
		{500, time.Hour},
		{2000, 24 * time.Hour},
	}
	// Web form submissions: keyed by client IP.
	limitsFormSend = []rateLimit{
		{3, time.Second},
		{20, time.Minute},
		{100, time.Hour},
		{500, 24 * time.Hour},
	}
)
