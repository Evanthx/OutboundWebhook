package handler

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"github.com/temporalio/outbound-webhook/service"
)

func TestCategorize(t *testing.T) {
	require.Equal(t, service.CategoryRateLimited, categorize(429))
	require.Equal(t, service.CategoryUserError, categorize(401))
	require.Equal(t, service.CategoryUserError, categorize(404))
	require.Equal(t, service.CategoryTransient, categorize(500))
	require.Equal(t, service.CategoryTransient, categorize(408))
	require.Equal(t, service.CategoryUserError, categorize(418)) // other 4xx -> user
}

// runDoWebhook executes DoWebhookRequest through the activity test environment so
// that activity.GetLogger has a valid activity context. The activity runs against
// the passed-in Activities instance, so its rate-limit cache state is preserved.
func runDoWebhook(t *testing.T, a *Activities, req service.WebhookRequest, waiterID string) (service.WebhookResponse, error) {
	t.Helper()
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestActivityEnvironment()
	env.RegisterActivity(a.DoWebhookRequest)

	val, err := env.ExecuteActivity(a.DoWebhookRequest, req, waiterID)
	if err != nil {
		return service.WebhookResponse{}, err
	}
	var resp service.WebhookResponse
	require.NoError(t, val.Get(&resp))
	return resp, nil
}

func appErrType(t *testing.T, err error) (string, bool) {
	t.Helper()
	var appErr *temporal.ApplicationError
	if err == nil {
		return "", false
	}
	require.ErrorAs(t, err, &appErr)
	return appErr.Type(), appErr.NonRetryable()
}

func TestDoWebhookRequest_Success(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "bar", r.URL.Query().Get("foo"))
		require.Equal(t, "hv", r.Header.Get("X-H"))
		w.Header().Set("X-Resp", "ok")
		w.WriteHeader(200)
		_, _ = w.Write([]byte("hello"))
	}))
	defer srv.Close()

	a := NewActivities(nil)
	resp, err := runDoWebhook(t, a, service.WebhookRequest{
		URL:         srv.URL,
		Method:      "GET",
		QueryParams: map[string]string{"foo": "bar"},
		Headers:     map[string]string{"X-H": "hv"},
	}, "wf-1")
	require.NoError(t, err)
	require.Equal(t, 200, resp.StatusCode)
	require.Equal(t, "hello", resp.Body)
	require.Equal(t, []string{"ok"}, resp.Headers["X-Resp"])
}

func TestDoWebhookRequest_Classifies(t *testing.T) {
	for _, tc := range []struct {
		status       int
		wantType     string
		wantNonRetry bool
	}{
		{429, service.CategoryRateLimited, true},
		{401, service.CategoryUserError, true},
		{500, service.CategoryTransient, false},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(tc.status)
		}))
		a := NewActivities(nil)
		_, err := runDoWebhook(t, a, service.WebhookRequest{URL: srv.URL}, "wf-1")
		gotType, gotNonRetry := appErrType(t, err)
		require.Equal(t, tc.wantType, gotType, "status %d", tc.status)
		require.Equal(t, tc.wantNonRetry, gotNonRetry, "status %d", tc.status)
		srv.Close()
	}
}

// A live cache entry gates the call: the activity returns RateLimited WITHOUT
// making the HTTP request, and registers the caller as a waiter for early wake.
func TestDoWebhookRequest_GateBlocksWhenCached(t *testing.T) {
	hits := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		w.WriteHeader(200)
	}))
	defer srv.Close()

	a := NewActivities(nil)
	req := service.WebhookRequest{URL: srv.URL, Username: "bob"}
	key := service.RateLimitKey(req)
	a.lim.mark(key, time.Now(), "other-wf") // pre-limited by a different caller

	_, err := runDoWebhook(t, a, req, "my-wf")
	gotType, nonRetry := appErrType(t, err)
	require.Equal(t, service.CategoryRateLimited, gotType)
	require.True(t, nonRetry)
	require.Equal(t, 0, hits)                                         // no HTTP call was made
	require.Equal(t, []string{"other-wf", "my-wf"}, a.lim.clear(key)) // registered as a waiter
}

// A 429 caches the key (registering the caller as a waiter) so subsequent callers
// are gated for the TTL.
func TestDoWebhookRequest_429CachesKey(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(429)
	}))
	defer srv.Close()

	a := NewActivities(nil)
	req := service.WebhookRequest{URL: srv.URL}
	key := service.RateLimitKey(req)
	require.False(t, a.lim.limited(key, time.Now()))

	_, err := runDoWebhook(t, a, req, "my-wf")
	gotType, _ := appErrType(t, err)
	require.Equal(t, service.CategoryRateLimited, gotType)
	require.True(t, a.lim.limited(key, time.Now()))       // key is now cached
	require.Equal(t, []string{"my-wf"}, a.lim.clear(key)) // caller registered as waiter
}

// A successful call clears the key so it is no longer rate-limited.
func TestDoWebhookRequest_SuccessClearsKey(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
	}))
	defer srv.Close()

	a := NewActivities(nil)
	req := service.WebhookRequest{URL: srv.URL}
	key := service.RateLimitKey(req)
	// An expired entry with a lingering waiter (the live-entry case would gate the
	// call instead of reaching the success path).
	a.lim.mark(key, time.Now().Add(-2*rateLimitWindow), "old-waiter")

	_, err := runDoWebhook(t, a, req, "my-wf")
	require.NoError(t, err)
	require.False(t, a.lim.limited(key, time.Now())) // success cleared the key
	require.Empty(t, a.lim.clear(key))               // waiters cleared too
}
