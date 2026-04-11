# Tests

## Running

```sh
go test ./...
```

Run with verbose output to see each test case:

```sh
go test ./... -v
```

Run a single test or group by name:

```sh
go test -run TestHandleSend ./...
go test -run TestEndpointCRUD/create ./...
```

The suite currently contains 173 passing test cases across two files. No external services, mocks, or test databases need to be set up — everything runs in-process against a temporary BoltDB file that is created and torn down per test.

## Test files

### `unit_test.go` — pure function tests

Tests for functions that take no I/O and have no side effects. All tests run in parallel.

| Test | What it covers |
|------|----------------|
| `TestValidUsername` | 7 valid and 7 invalid username strings |
| `TestLabelFromUA` | User-Agent string → browser/OS label (Chrome, Firefox, Edge, Safari, Android, iOS, unknown) |
| `TestResolveField` | All 7 combinations of preset/override/caller-value logic |
| `TestApplyConfigDefaults` | Zero config gets `Msg.Override=true`; non-zero config is left unchanged |
| `TestScheme` | `X-Forwarded-Proto` header, TLS state, and neither |
| `TestRateLimiter` | Allows within limit; blocks at limit; independent keys; entries outside window not counted; tighter window enforced when longer window is not full |
| `TestRateLimiter_Cleanup` | Stale keys (last event > 25 h ago) removed; fresh keys retained |
| `TestClientIP` | First IP from `X-Forwarded-For` chain; single value; falls back to `RemoteAddr`; header takes precedence over `RemoteAddr` |
| `TestGenerateToken` | Output is 32-char hex; two successive calls differ |
| `TestGeneratePairCode` | Output is 6 decimal digits; 100 calls produce no duplicates |
| `TestParseIncomingFields_JSON` | Known fields extracted; `body` alias maps to `msg`; `msg` wins over `body`; empty body returns empty map; empty format treated as JSON |
| `TestParseIncomingFields_Form` | Form fields extracted; unknown keys ignored |
| `TestParseIncomingFields_Headers` | All 8 `X-*` headers extracted; absent headers not present in map |

### `main_test.go` — handler and integration tests

Tests for HTTP handlers and the event-tracking helpers. Each test that touches the database calls `setupTestDB`, which opens a fresh BoltDB in a `t.TempDir()` directory and registers a teardown via `defer`.

#### Infrastructure

**`setupTestDB`** opens a real BoltDB instance (all 10 buckets created, VAPID keys generated) in a temp directory. Each test gets a clean database with no shared state.

**`mustInitTemplates`** parses `profile.html` and `form.html` from the embedded filesystem. Called by any test that exercises a page-rendering handler. Safe to call multiple times.

**Fixtures** — three helpers insert pre-built records directly into BoltDB, bypassing HTTP, to minimise boilerplate:
- `fixtureRegistered(t, username)` — creates a home record and a browser subscription; returns `(subToken, pushEndpointURL)`
- `fixtureEndpoint(t, username, subToken)` — creates a send endpoint targeting that browser; returns `endpointToken`
- `fixtureForm(t, username, subToken)` — creates a form-only record with a pre-registered form token; returns `(endpointToken, formToken)`

**`installMockSend`** — replaces the `sendNotification` package-level variable with a recorder that returns a configurable HTTP status code. The original function is restored via the returned cleanup. All push-dispatch tests use this to avoid real network calls.

#### Browser registration

| Test | Scenario |
|------|----------|
| `TestHandleRegister_Success` | Valid registration writes home + sub records and endpoint index entry |
| `TestHandleRegister_DuplicateUsername` | Returns 409 with "already taken" |
| `TestHandleRegister_DuplicateEndpoint` | Returns 409 when push endpoint already registered |
| `TestHandleRegister_InvalidUsername` | Returns 400 for short, spaced, or dotted usernames |
| `TestHandleRegister_MissingEndpoint` | Returns 400 when subscription endpoint is empty |
| `TestHandleRegister_MalformedJSON` | Returns 400 for non-JSON body |
| `TestHandleCheckBrowser_Registered` | Returns `registered: true` with username |
| `TestHandleCheckBrowser_NotRegistered` | Returns `registered: false` |
| `TestHandleCheckBrowser_MissingEndpoint` | Returns 400 |

#### Pairing flow

| Test | Scenario |
|------|----------|
| `TestPairingFlow_Success` | Full two-step flow: generate link code → join with new browser; verifies new sub in index and code deleted |
| `TestHandleLinkCode_NoAuth` | Returns 403 when `X-Browser-Endpoint` header missing |
| `TestHandleJoin_InvalidCode` | Returns 400 for unknown code |
| `TestHandleJoin_ExpiredCode` | Returns 400 with "expired" message for past-expiry code |
| `TestHandleRecover_Found` | Returns username for a known push endpoint |
| `TestHandleRecover_NotFound` | Returns 404 for unknown push endpoint |

#### Browser management

| Test | Scenario |
|------|----------|
| `TestHandleListBrowsers` | Returns list with `IsCurrent: true` for the authenticating browser |
| `TestHandleListBrowsers_EmptyIsArray` | Response body is `[]`, never `null` |
| `TestHandleUpdateBrowser_Success` | Renames browser and verifies DB |
| `TestHandleUpdateBrowser_NotFound` | Returns 404 for unknown sub token |
| `TestHandleUpdateBrowser_EmptyLabel` | Returns 400 for blank label |
| `TestHandleDeleteBrowser_LastBrowser_DeletesProfile` | Deletes home record, sub, endpoint index, and send endpoints when last browser removed |
| `TestHandleDeleteBrowser_NotLastBrowser_ProfileSurvives` | Profile survives when other browsers remain |
| `TestHandleDeleteBrowser_NotFound` | Returns 404 |

#### Browser pruning

| Test | Scenario |
|------|----------|
| `TestHandlePruneBrowsers` | Removes browsers with `LastPushStatus` 410/404, cleans up endpoint index and endpoint `BrowserTokens` lists |
| `TestHandlePruneBrowsers_NoneToRemove` | Returns `{"pruned": 0}` when all browsers are healthy |

#### Guest browsers

| Test | Scenario |
|------|----------|
| `TestHandleGuestSubscribe_Success` | Guest sub appears in owner's browser list with `IsGuest: true` |
| `TestHandleGuestSubscribe_WithLabel` | Custom label stored and returned |
| `TestHandleGuestSubscribe_ProfileNotFound` | Returns 404 for unknown profile |
| `TestHandleGuestSubscribe_DuplicateEndpoint` | Returns 409 |
| `TestHandleGuestSubscribe_BlockedFromManagement` | Guest's push endpoint returns 403 from `authBrowser` |
| `TestHandleGuestSubscribe_DisabledProfile` | Returns 403 when owner has disabled guest signups |
| `TestHandleCheckBrowser_GuestReportsIsGuest` | `check-browser` response includes `isGuest: true` |
| `TestHandleGuestUnsubscribe_Success` | Guest removed from browser list after DELETE |
| `TestHandleGuestUnsubscribe_OwnerBlocked` | Owner cannot use the guest unsubscribe endpoint |
| `TestHandleDeleteBrowser_GuestNotCountedForProfileTeardown` | Profile is torn down when last *owner* browser removed, even if guests remain; all guest subs are also cleaned up |

#### Rate limiting

| Test | Scenario |
|------|----------|
| `TestRateLimit_Register` | `handleRegister` returns 429 once the per-minute IP limit is exhausted |
| `TestRateLimit_Join` | `handleJoin` returns 429 once the per-minute IP limit is exhausted |
| `TestRateLimit_GuestSubscribe` | `handleGuestSubscribe` returns 429 once the per-minute IP limit is exhausted |
| `TestRateLimit_Send` | `handleSend` returns 429 once the per-second endpoint-token limit is exhausted |
| `TestRateLimit_FormSend` | `handleFormSend` returns 429 once the per-second IP limit is exhausted |

#### Resource caps

| Test | Scenario |
|------|----------|
| `TestBrowserCap_GuestSubscribe` | Returns 409 with "browser limit" when a profile already has `maxBrowsersPerProfile` (30) browsers |
| `TestBrowserCap_Join` | Returns 409 with "browser limit" when a join would exceed 30 browsers |
| `TestEndpointCap` | Returns 409 with "endpoint limit" when a profile already has `maxEndpointsPerProfile` (5) endpoints |
| `TestFormCap` | Returns 409 with "endpoint limit" when the shared cap is full (forms and endpoints share the same limit and bucket) |

#### Profile settings

| Test | Scenario |
|------|----------|
| `TestHandleSettings_GetAndUpdate` | Default is `guestSignupsEnabled: true`; PUT toggles it; GET confirms the change |

#### Send endpoints

| Test | Scenario |
|------|----------|
| `TestEndpointCRUD/create` | Returns 201 with token and default name; browser tokens default to all current browsers |
| `TestEndpointCRUD/list` | Lists the created endpoint |
| `TestEndpointCRUD/update_name` | PATCH renames to "Deploy Hook" |
| `TestEndpointCRUD/update_config_valid` | PUT accepts valid `EndpointConfig` |
| `TestEndpointCRUD/update_config_invalid_format` | Returns 400 for `"xml"` format |
| `TestEndpointCRUD/update_config_invalid_auth_type` | Returns 400 for `"basic"` auth type |
| `TestEndpointCRUD/update_config_auth_missing_key` | Returns 400 when auth type set but key/value missing |
| `TestEndpointCRUD/update_config_bad_ttl` | Returns 400 for negative TTL |
| `TestEndpointCRUD/update_config_bad_urgency` | Returns 400 for `"critical"` urgency |
| `TestEndpointCRUD/update_config_topic_too_long` | Returns 400 for topic > 32 chars |
| `TestEndpointCRUD/delete` | DELETE removes endpoint; subsequent list returns empty |
| `TestEndpointCRUD/delete_not_found` | Returns 404 for unknown token |

#### Web form lifecycle

| Test | Scenario |
|------|----------|
| `TestFormCRUD/create_via_API` | `handleCreateForm` returns 201 with `form_only: true`, a populated `form_url`, no webhook URL, and browser tokens defaulting to all current browsers |
| `TestFormCRUD/appears_in_list_as_form_only` | List endpoint returns the form with `form_only: true` and no `url` |
| `TestFormCRUD/form_page_renders` | Form page returns 200 for the auto-generated slug |
| `TestFormCRUD/get_form_config` | `handleGetFormConfig` returns name and config (no auth credentials) |
| `TestFormCRUD/update_form_slug` | PATCH updates the slug; response `form_url` ends with the new slug |
| `TestFormCRUD/old_slug_404_after_rename` | Old token returns 404 from `handleFormPage` after a rename |
| `TestFormCRUD/delete_form_record_removes_page` | `handleDeleteEndpoint` removes the form; its slug then returns 404 |
| `TestHandleFormPage_NotFound` | Returns 404 for unknown form token |
| `TestHandleUpdateFormToken_InvalidSlug` | Returns 400 for slug containing spaces |

#### Sending notifications (`handleSend`)

| Test | Scenario |
|------|----------|
| `TestHandleSend_JSON_Success` | JSON body, mock 201 — returns `{sent:1, failed:0}`; payload `body` field matches |
| `TestHandleSend_Form_Success` | `application/x-www-form-urlencoded` body with `RequestFormatForm` endpoint |
| `TestHandleSend_Headers_Success` | `X-Msg` header with `RequestFormatHeaders` endpoint |
| `TestHandleSend_FixedPreset_CallerIgnored` | Caller value blocked when `Override: false` |
| `TestHandleSend_OverrideWithFallback` | Empty caller body falls back to preset "Hello World" |
| `TestHandleSend_AuthHeader_Success` | Correct secret header passes auth |
| `TestHandleSend_AuthHeader_Fail` | Missing secret returns 401 |
| `TestHandleSend_AuthQuery_Success` | Correct `?token=` query param passes auth |
| `TestHandleSend_GoneSubscription_MarkedAndSkipped` | 410 response marks `LastPushStatus=410` on the sub; a subsequent send skips that browser without calling the push service again |
| `TestHandleSend_MultipleBrowsers` | Sends to two browsers in parallel; both push calls recorded |
| `TestHandleSend_TitleFallsBackToLabel` | Title defaults to browser label when not provided |
| `TestHandleSend_EndpointNotFound` | Returns 404 for unknown endpoint token |
| `TestHandleSend_BodyAlias` | `"body"` key in JSON maps to notification body |
| `TestHandleSend_IncrementsCounters` | `SendCount` and per-hour event count incremented on endpoint; `PushCount`, `LastPushStatus`, `LastPushAt`, and per-hour event count incremented on browser sub |

#### Sending notifications via web form (`handleFormSend`)

| Test | Scenario |
|------|----------|
| `TestHandleFormSend_Success` | Creates a form via `fixtureForm`, resolves fields, dispatches push, increments `FormCount` and form event log |
| `TestHandleFormSend_NotFound` | Returns 404 for unknown form token |

#### Event helpers

| Test | Scenario |
|------|----------|
| `TestEventHelpers` | `appendEvent` writes timestamped keys; `countRecentEvents` counts only those within the requested window; older entries not counted |

#### Validation helpers

| Test | Scenario |
|------|----------|
| `TestValidFormToken` | Valid: single char, alphanumeric, hyphens, underscores, up to 64 chars. Invalid: empty, 65 chars, spaces, dots, slashes |

#### Page rendering

| Test | Scenario |
|------|----------|
| `TestHandleProfilePage_ExistingUser` | Returns 200 and HTML containing the username |
| `TestHandleProfilePage_NonexistentUser` | Returns 404 |
| `TestHandleVapidKey` | Returns 200 with non-empty `publicKey` JSON |

#### Mux routing

| Test | Scenario |
|------|----------|
| `TestMuxRouting` | Smoke-tests `GET /`, `GET /api/vapid-public-key`, `POST /api/check-browser`, and `GET /nosuchuser` through a real `httptest.Server` |

## Design notes

**No global state between tests.** Each test calls `setupTestDB` which opens a new BoltDB in a fresh temp directory and assigns it to the package-level `db`. The teardown closes and nils the handle. Tests that don't call `setupTestDB` (the unit tests) never touch `db`.

**Real templates.** `mustInitTemplates` parses the actual embedded HTML files. This catches template syntax errors and ensures the profile/form pages would render in production.

**Synchronous handler calls.** Handlers are called directly via `serve(handler, r)` using `httptest.NewRecorder()`. Path values are injected with `r.SetPathValue`. This is faster than going through the mux and avoids port allocation for most tests; `TestMuxRouting` uses a real `httptest.Server` to verify routing works end-to-end.

**Push dispatch is always mocked.** The package-level `sendNotification` variable is swapped out by `installMockSend` before any test that triggers a push. The mock records every call and returns a configurable HTTP status code. Real VAPID signing and network I/O are never exercised.

**410 cleanup is deferred.** When a push service returns 410, `handleSend` records `LastPushStatus=410` on the subscription but does not delete it. Dead subscriptions are removed on the next call to `handlePruneBrowsers`. Subsequent sends to a 410-marked subscription skip the push call without contacting the push service again.
