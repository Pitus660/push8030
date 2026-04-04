# WebNotify

A self-hosted web push notification gateway. You register one or more browsers, create named send endpoints, then POST to an endpoint URL from any script or webhook to deliver a browser notification — no app, no email, no third-party service.

## Purpose

Designed to bridge tools like Grafana, Alertmanager, or custom shell scripts to browser notifications without middleware. Each send endpoint has its own URL and configurable behaviour: preset field values, control over which fields callers can override, choice of input format (JSON / form / HTTP headers), and optional token authentication.

## How It Works

1. Visit the landing page, choose a username — this creates your profile.
2. On `/{username}`, register the current browser (stores a Web Push subscription).
3. Create a send endpoint — get back a URL like `/api/send/<token>`.
4. POST to that URL from anywhere; all registered browsers receive the notification via Web Push.
5. The service worker (`sw.js`) receives the push event and calls `showNotification`.

Browser registration uses a pairing-code flow so the same profile can be accessed from multiple browsers without a password. A profile and its username are freed when the last browser is removed.

## Core Files

| File | Role |
|------|------|
| `main.go` | Entire backend: HTTP handlers, BoltDB persistence, VAPID key management, Web Push dispatch |
| `static/profile.html` | Single-page profile UI — browser list, endpoint list, config panel, curl example, test button. Rendered server-side as a Go template (injects `username`). All subsequent data loaded via fetch. |
| `static/index.html` | Landing page — username entry / registration start |
| `static/sw.js` | Service worker — handles `push` events and `notificationclick`. Uses `skipWaiting` + `clients.claim` for immediate activation. |

## Data Model (`main.go`)

All state is in a single BoltDB file (`webnotify.db`). Six buckets:

| Bucket | Key | Value |
|--------|-----|-------|
| `homes` | username | `homeRecord` — profile creation time |
| `subs` | browser token (hex) | `subRecord` — Web Push subscription + label |
| `endpoints_index` | push endpoint URL | browser token (dedup guard) |
| `send_endpoints` | send token (hex) | `sendEndpRecord` — name, username, browser token list, `EndpointConfig` |
| `paircodes` | 6-digit code | `pairCodeRecord` — username + expiry (5 min TTL) |
| `vapid` | `"private"` / `"public"` | VAPID key pair (generated once on first run) |

## Endpoint Configuration (`EndpointConfig`)

Each send endpoint carries an `EndpointConfig` with eight notification fields (`msg`, `title`, `ttl`, `urgency`, `topic`, `icon`, `url`, `tag`). Each field is a `FieldConfig{Value, Override}`:

- `Value` — preset sent on every notification regardless of caller
- `Override: true` — caller is allowed to supply/replace the value

Three request formats: `json` (default), `form`, `headers` (reads `X-Msg`, `X-Title`, etc.).  
Two auth modes: `header` or `query` — both compare a key/value token.

Default for new endpoints: `msg` has `Override: true`, `Value: "Hello World"` — so the curl example and test button are immediately usable.

## API Routes

```
GET  /                                                   landing page
GET  /{username}                                         profile page
GET  /sw.js                                              service worker
GET  /api/vapid-public-key                               VAPID public key

POST /api/check-browser                                  check if browser is registered
POST /api/register                                       register new profile + browser
POST /api/recover                                        start pairing from existing profile
POST /api/join                                           complete pairing with code

POST   /api/profile/{username}/link-code                 generate pairing code
GET    /api/profile/{username}/browsers                  list browsers
PATCH  /api/profile/{username}/browsers/{token}          rename browser
DELETE /api/profile/{username}/browsers/{token}          remove browser (cleans up profile if last)

GET    /api/profile/{username}/endpoints                 list send endpoints
POST   /api/profile/{username}/endpoints                 create endpoint
PATCH  /api/profile/{username}/endpoints/{token}         rename / retarget endpoint
PUT    /api/profile/{username}/endpoints/{token}/config  update EndpointConfig
DELETE /api/profile/{username}/endpoints/{token}         delete endpoint

POST /api/send/{endpointToken}                           send notification (unauthenticated by default)
```

Profile management routes require a `X-Browser-Token` header matching a registered browser on that profile.

## Running

```sh
go build -o webnotify .
PORT=8080 DB_PATH=webnotify.db ./webnotify
```

Environment variables: `PORT` (default `8080`), `DB_PATH` (default `webnotify.db`).

## Dependencies

- `github.com/SherClockHolmes/webpush-go` — VAPID signing and Web Push dispatch
- `go.etcd.io/bbolt` — embedded key/value store
- No frontend build step; all JS is vanilla, inlined in `profile.html`
