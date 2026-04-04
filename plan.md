# WebNotify — Full Implementation Spec

## Overview

A web push notification service. Users register browsers, grouped under a username-based profile. The profile page manages registered browsers and named API endpoints. No passwords, no email — identity is proven by already having a registered browser.

---

## Core Concepts

- **Username** — the profile identifier, chosen at registration. URL-safe, e.g. `/<username>` is the profile page.
- **Browser** — a registered push subscription, tied to a username. Identified by its push endpoint URL (stable per browser+origin+VAPID key).
- **API Endpoint** — a named, user-created webhook. POSTing to it sends a push notification to a configured subset of the user's browsers. A user can have many endpoints.

---

## User Flows

### 1. First-time registration (new browser, new username)

1. User visits `/`
2. Clicks **Register this browser** — browser requests push permission and subscribes
3. User enters a desired username
4. Server checks: username does not exist → creates profile, stores subscription under that username, sets a label for the browser (parsed from User-Agent, e.g. "Chrome on Windows")
5. Redirect to `/<username>`

### 2. First-time registration (new browser, username taken)

1. Same as above up to step 4
2. Server checks: username exists → return error `"Username already taken"`
3. User must choose a different username — no other path in from a cold unregistered browser

### 3. Returning browser ("take me to my profile")

1. User visits `/`
2. Clicks **Go to my profile** (shown alongside Register)
3. Browser re-subscribes (or uses existing subscription) and sends endpoint to server
4. Server looks up endpoint in `endpoints` bucket → finds username → redirects to `/<username>`
5. If not found → show message "This browser isn't registered yet" with option to register

### 4. Linking a new browser to an existing profile

1. On `/<username>`, authenticated via registered browser, click **Link new browser**
2. Server generates a 6-digit numeric code, stores it with 5-minute TTL against the username
3. Code displayed on profile page with countdown timer
4. On the new browser: visit `/`, click **Join existing profile**, enter the 6-digit code
5. Browser subscribes to push, sends `{ endpoint, code }` to server
6. Server validates code (exists, not expired, matches username) → adds new subscription to profile, clears code
7. New browser redirects to `/<username>`

### 5. Visiting homepage with a registered browser

Homepage detects (via the push subscription endpoint lookup) that this browser is already registered and shows a **Go to my profile** button prominently, potentially auto-redirecting after a moment.

---

## Profile Page `/<username>`

Served to anyone with the URL but **write actions** (delete browser, create/edit endpoint, generate link code) require the request to come from a registered browser in that profile. Implement this as a middleware: on any mutating request, the browser re-sends its push endpoint, server confirms it belongs to `<username>`.

### Sections

#### Browsers

List of all registered browsers in this profile:

- Label (auto-set from User-Agent on registration, editable)
- Registered date
- "This browser" badge if it's the current one
- Delete button (with warning if it's the last browser — deleting it means losing access)

**Link new browser** button → generates and displays 6-digit code with 5-minute countdown.

#### API Endpoints

List of the user's named API endpoints. Each endpoint has:

- **Name** — user-defined, e.g. "Home Assistant", "GitHub Actions"
- **URL** — `POST /api/send/<endpointToken>` — displayed, copyable
- **Target browsers** — multi-select of the user's registered browsers; notifications go to all selected ones. Defaults to all.
- **Created date**
- Edit and Delete buttons

**Add endpoint** button → creates a new endpoint with a generated token, default name "New Endpoint", targeting all current browsers.

Curl example shown per endpoint.

---

## API Routes

```
GET  /                          — homepage
GET  /sw.js                     — service worker

GET  /api/vapid-public-key      — returns { publicKey }

POST /api/check-browser         — body: { endpoint }
                                  returns: { registered: bool, username?: string }

POST /api/register              — body: { subscription, username }
                                  returns: { username } or error

POST /api/recover               — body: { subscription }
                                  redirects to /<username> or returns not found

POST /api/join                  — body: { subscription, code }
                                  returns: { username } or error

GET  /<username>                — profile page (HTML)

POST /api/profile/<username>/link-code
                                — auth required; generates 6-digit code
                                  returns: { code, expiresAt }

GET  /api/profile/<username>/browsers
                                — auth required; returns browser list

PATCH /api/profile/<username>/browsers/<subToken>
                                — auth required; body: { label }

DELETE /api/profile/<username>/browsers/<subToken>
                                — auth required

GET  /api/profile/<username>/endpoints
                                — auth required; returns endpoint list

POST /api/profile/<username>/endpoints
                                — auth required; creates new endpoint
                                  returns created endpoint object

PATCH /api/profile/<username>/endpoints/<endpointToken>
                                — auth required; body: { name?, browserTokens? }

DELETE /api/profile/<username>/endpoints/<endpointToken>
                                — auth required

POST /api/send/<endpointToken>  — public; body: { title, body, icon?, url? }
                                  fans out to configured browsers
                                  returns: { sent: N, failed: N }
```

### Auth middleware

For all `/api/profile/<username>/*` routes:

- Client sends its push endpoint in header `X-Browser-Endpoint`
- Server looks up endpoint → confirms it belongs to `<username>` → proceeds
- If not found or wrong profile → 403

---

## Database Schema (BoltDB)

```
bucket: homes
  key:   username (string)
  value: { createdAt: time }

bucket: subs
  key:   subToken (hex, 16 bytes random)
  value: { sub: WebpushSubscription, username: string, label: string, createdAt: time }

bucket: endpoints_index
  key:   pushEndpointURL (the full URL string)
  value: subToken

bucket: send_endpoints
  key:   endpointToken (hex, 16 bytes random)
  value: { name: string, username: string, browserTokens: []string, createdAt: time }

bucket: paircodes
  key:   6-digit code (string)
  value: { username: string, expiresAt: time }

bucket: vapid
  key:   "private" / "public"
  value: key string
```

---

## Push Notification Fan-out

When `POST /api/send/<endpointToken>` is called:

1. Look up the send endpoint → get `browserTokens` list
2. For each token, look up sub in `subs` bucket
3. Send push notification concurrently (goroutines + WaitGroup)
4. If any push returns 410/404 → delete that sub and remove from endpoint's browserTokens
5. Return `{ sent: N, failed: N }`

---

## Frontend Notes

- Single-page profile dashboard, no framework required, vanilla JS is fine
- Match the existing dark theme (CSS vars already established in `index.html`)
- Homepage: detect existing registration via `POST /api/check-browser` on load, show **Go to my profile** prominently if registered, **Register** otherwise
- Profile page is server-rendered HTML shell with JS fetching the API for dynamic content
- Browser label editing: inline edit on click
- Endpoint target browsers: checkbox list, auto-saves on change

---

## Existing Code to Keep

- VAPID key generation and persistence in BoltDB — keep as-is
- `webpush.SendNotification` call pattern — keep as-is
- `static/sw.js` — keep as-is, no changes needed
- `//go:embed static` — keep, add profile page template to static folder
- `scheme()` and `generateToken()` helpers — keep as-is

---

## Stack

- Go 1.22, stdlib `net/http` with method+path routing
- BoltDB for persistence
- `github.com/SherClockHolmes/webpush-go` for push
- Vanilla JS frontend, no build step
- All frontend assets embedded via `//go:embed`
