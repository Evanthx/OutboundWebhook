// Package service holds the shared Nexus contracts for the outbound-webhook sample:
// service/operation names, request/response types, error categories, and the wake signal.
package service

const (
	// ServiceName is the Nexus service name exposed by the handler.
	ServiceName = "outbound-webhook-service"
	// OpInvokeWebhook is the Nexus operation that performs the outbound HTTP call.
	OpInvokeWebhook = "invoke-webhook"
	// EndpointName is the Nexus endpoint linking the caller namespace to the handler.
	EndpointName = "outbound-webhook-endpoint"
	// WakeSignalName wakes a rate-limited handler workflow early when a concurrent
	// call on the same key succeeds and clears the cache.
	WakeSignalName = "rate-limit-wake"
)

// Error categories, used as ApplicationError "Type" strings so the workflow can branch.
const (
	// CategoryRateLimited: HTTP 429 / Retry-After. Handled by the workflow's wait-and-retry loop.
	CategoryRateLimited = "RateLimited"
	// CategoryUserError: caller must fix (bad creds/request). Non-retryable, surfaced to the caller.
	CategoryUserError = "UserError"
	// CategoryTransient: server/network trouble. Retryable; a maintainer would investigate.
	CategoryTransient = "Transient"
)

// WebhookRequest describes a single outbound HTTP call.
type WebhookRequest struct {
	URL         string
	Method      string // GET, POST, ... (defaults to GET)
	Headers     map[string]string
	QueryParams map[string]string
	Username    string // HTTP basic auth
	Password    string
	APIKey      string // sent as "Authorization: Bearer <APIKey>"
	Body        string
	TimeoutSecs int // per-attempt HTTP timeout; <=0 means 30s
}

// WebhookResponse is the structured result of a WebhookRequest.
type WebhookResponse struct {
	StatusCode     int
	Status         string
	Headers        map[string][]string
	Body           string
	DurationMillis int64
}

// RateLimitKey identifies a rate-limit bucket by URL and caller identity.
func RateLimitKey(req WebhookRequest) string {
	identity := req.Username
	if identity == "" {
		identity = req.APIKey
	}
	if identity == "" {
		identity = "anon"
	}
	return req.URL + "|" + identity
}
