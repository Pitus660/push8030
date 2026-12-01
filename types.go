package main

import (
	"time"

	webpush "github.com/SherClockHolmes/webpush-go"
)

// --- Data types ---

type homeRecord struct {
	CreatedAt            time.Time `json:"created_at"`
	GuestSignupsDisabled bool      `json:"guest_signups_disabled,omitempty"`
	VAPIDPublicKey       string    `json:"vapid_public_key,omitempty"`
	VAPIDPrivateKey      string    `json:"vapid_private_key,omitempty"`
	SetupToken           string    `json:"setup_token,omitempty"`
}

type subRecord struct {
	Sub            webpush.Subscription `json:"sub"`
	Username       string               `json:"username"`
	Label          string               `json:"label"`
	CreatedAt      time.Time            `json:"created_at"`
	IsGuest        bool                 `json:"is_guest,omitempty"`
	LastPushStatus int                  `json:"last_push_status,omitempty"`
	LastPushAt     *time.Time           `json:"last_push_at,omitempty"`
	PushCount      int64                `json:"push_count,omitempty"`
}

type RequestFormat string

const (
	RequestFormatJSON    RequestFormat = "json"
	RequestFormatForm    RequestFormat = "form"
	RequestFormatHeaders RequestFormat = "headers"
)

type AuthType string

const (
	AuthTypeNone       AuthType = "none"
	AuthTypeHeader     AuthType = "header"
	AuthTypeQueryParam AuthType = "query"
)

type FieldConfig struct {
	Value    string `json:"value"`
	Override bool   `json:"override"`
}

type EndpointConfig struct {
	Msg           FieldConfig   `json:"msg"`
	Title         FieldConfig   `json:"title"`
	TTL           FieldConfig   `json:"ttl"`
	Urgency       FieldConfig   `json:"urgency"`
	Topic         FieldConfig   `json:"topic"`
	Icon          FieldConfig   `json:"icon"`
	Image         FieldConfig   `json:"image"`
	URL           FieldConfig   `json:"url"`
	Tag           FieldConfig   `json:"tag"`
	RequestFormat RequestFormat `json:"request_format"`
	AuthType      AuthType      `json:"auth_type"`
	AuthKey       string        `json:"auth_key"`
	AuthValue     string        `json:"auth_value"`
}

type sendEndpRecord struct {
	Name          string         `json:"name"`
	Username      string         `json:"username"`
	BrowserTokens []string       `json:"browser_tokens"`
	CreatedAt     time.Time      `json:"created_at"`
	Config        EndpointConfig `json:"config"`
	FormToken     string         `json:"form_token,omitempty"` // empty = form disabled
	FormOnly      bool           `json:"form_only,omitempty"`  // true = standalone form, no webhook URL
	SendCount     int64          `json:"send_count,omitempty"`
	FormCount     int64          `json:"form_count,omitempty"`
}

type pairCodeRecord struct {
	Username  string    `json:"username"`
	ExpiresAt time.Time `json:"expires_at"`
}

// --- API response types ---

type browserInfo struct {
	Token          string                `json:"token"`
	Label          string                `json:"label"`
	CreatedAt      time.Time             `json:"created_at"`
	IsCurrent      bool                  `json:"is_current"`
	IsGuest        bool                  `json:"is_guest,omitempty"`
	LastPushStatus int                   `json:"last_push_status"`
	LastPushAt     *time.Time            `json:"last_push_at,omitempty"`
	PushCount      int64                 `json:"push_count"`
	PushCountHour  int64                 `json:"push_count_hour"`
	Sub            *webpush.Subscription `json:"sub,omitempty"`
}

type sendResult struct {
	token      string
	sent       bool
	gone       bool // 410 or 404
	statusCode int  // 0 = network error (no HTTP response)
}

type endpointInfo struct {
	Token         string         `json:"token"`
	Name          string         `json:"name"`
	URL           string         `json:"url,omitempty"`
	FormURL       string         `json:"form_url,omitempty"`
	FormOnly      bool           `json:"form_only,omitempty"`
	BrowserTokens []string       `json:"browser_tokens"`
	CreatedAt     time.Time      `json:"created_at"`
	Config        EndpointConfig `json:"config"`
	SendCount     int64          `json:"send_count"`
	SendCountHour int64          `json:"send_count_hour"`
	FormCount     int64          `json:"form_count"`
	FormCountHour int64          `json:"form_count_hour"`
}
