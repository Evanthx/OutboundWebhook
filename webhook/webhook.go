// Package webhook is a reusable library for making rate-limit-aware outbound HTTP
// calls from Temporal. Callers make a single call to Execute (from workflow code)
// and the library handles the HTTP request, error classification, and rate
// limiting; the actual request runs in the DoWebhookRequest activity.
package webhook

const (
	// WakeSignalName wakes a rate-limited workflow early when a concurrent call on
	// the same key succeeds and clears the cache.
	WakeSignalName = "rate-limit-wake"
)

// Error categories, used as ApplicationError "Type" strings so callers can branch.
const (
	// ErrorRateLimited: HTTP 429. Handled by Execute's wait-and-retry loop.
	ErrorRateLimited = "RateLimited"
	// ErrorUserError: caller must fix (bad creds/request). Non-retryable, surfaced.
	ErrorUserError = "UserError"
	// ErrorRetriable: Any error that we should retry instead of immediately failing.
	ErrorRetriable = "Retriable Error"
	// ErrorNonRetriable: Any error that will not succeed on retry so should just fail
	ErrorNonRetriable = "NonRetriable Error"
)

// Request describes a single outbound HTTP call.
type Request struct {
	URL         string
	Method      string // GET, POST, ... (defaults to GET)
	Headers     map[string]string
	QueryParams map[string]string
	Username    string // HTTP basic auth
	Password    string
	// APIKeyEnvVar is the NAME of an environment variable holding a secret API key.
	// It is resolved on the worker at call time (via os.Getenv), so the secret never
	// appears in the request payload or workflow history.
	APIKeyEnvVar string
	// APIKeyParam controls where the resolved secret is injected: if non-empty, as
	// this query parameter (e.g. "key"); if empty, as an "Authorization: Bearer" header.
	APIKeyParam string
	Body        string
	TimeoutSecs int // per-attempt HTTP timeout; <=0 means 30s
}

// Response is the structured result of a Request.
type Response struct {
	StatusCode     int
	Status         string
	Headers        map[string][]string
	Body           string
	DurationMillis int64
}

// RateLimitKey identifies a rate-limit bucket by URL and caller identity. Identity
// is the basic-auth username, else the API-key env var NAME (never the secret),
// else "anon".
func RateLimitKey(req Request) string {
	identity := req.Username
	if identity == "" {
		identity = req.APIKeyEnvVar
	}
	if identity == "" {
		identity = "anon"
	}
	return req.URL + "|" + identity
}
