package webhook

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
)

func TestCategorize(t *testing.T) {
	require.Equal(t, ErrorRateLimited, categorize(429))
	require.Equal(t, ErrorUserError, categorize(401))
	require.Equal(t, ErrorUserError, categorize(404))
	require.Equal(t, ErrorRetriable, categorize(500))
	require.Equal(t, ErrorRetriable, categorize(408))
	require.Equal(t, ErrorUserError, categorize(418)) // other 4xx -> user
}

// runDoWebhook executes DoWebhookRequest through the activity test environment so
// that activity.GetLogger has a valid activity context. The activity runs against
// the passed-in Client, so its rate-limit cache state is preserved.
func runDoWebhook(t *testing.T, c *Client, req Request, waiterID string) (Response, error) {
	t.Helper()
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestActivityEnvironment()
	env.RegisterActivity(c.DoWebhookRequest)

	val, err := env.ExecuteActivity(c.DoWebhookRequest, req, waiterID)
	if err != nil {
		return Response{}, err
	}
	var resp Response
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

	c := New(nil)
	resp, err := runDoWebhook(t, c, Request{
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
		{429, ErrorRateLimited, true},
		{401, ErrorUserError, true},
		{500, ErrorRetriable, false},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(tc.status)
		}))
		c := New(nil)
		_, err := runDoWebhook(t, c, Request{URL: srv.URL}, "wf-1")
		gotType, gotNonRetry := appErrType(t, err)
		require.Equal(t, tc.wantType, gotType, "status %d", tc.status)
		require.Equal(t, tc.wantNonRetry, gotNonRetry, "status %d", tc.status)
		srv.Close()
	}
}

// A live cache entry gates the call: RateLimited is returned WITHOUT making the
// HTTP request, and the caller is registered as a waiter.
func TestDoWebhookRequest_GateBlocksWhenCached(t *testing.T) {
	hits := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		w.WriteHeader(200)
	}))
	defer srv.Close()

	c := New(nil)
	req := Request{URL: srv.URL, Username: "bob"}
	key := RateLimitKey(req)
	c.lim.mark(key, time.Now(), "other-wf") // pre-limited by a different caller

	_, err := runDoWebhook(t, c, req, "my-wf")
	gotType, nonRetry := appErrType(t, err)
	require.Equal(t, ErrorRateLimited, gotType)
	require.True(t, nonRetry)
	require.Equal(t, 0, hits)                                         // no HTTP call was made
	require.Equal(t, []string{"other-wf", "my-wf"}, c.lim.clear(key)) // registered as a waiter
}

// A 429 caches the key (registering the caller as a waiter).
func TestDoWebhookRequest_429CachesKey(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(429)
	}))
	defer srv.Close()

	c := New(nil)
	req := Request{URL: srv.URL}
	key := RateLimitKey(req)
	require.False(t, c.lim.limited(key, time.Now()))

	_, err := runDoWebhook(t, c, req, "my-wf")
	gotType, _ := appErrType(t, err)
	require.Equal(t, ErrorRateLimited, gotType)
	require.True(t, c.lim.limited(key, time.Now()))       // now cached
	require.Equal(t, []string{"my-wf"}, c.lim.clear(key)) // caller registered as waiter
}

// A successful call clears the key so it is no longer rate-limited.
func TestDoWebhookRequest_SuccessClearsKey(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
	}))
	defer srv.Close()

	c := New(nil)
	req := Request{URL: srv.URL}
	key := RateLimitKey(req)
	// An expired entry with a lingering waiter (the live-entry case would gate the
	// call instead of reaching the success path).
	c.lim.mark(key, time.Now().Add(-2*rateLimitWindow), "old-waiter")

	_, err := runDoWebhook(t, c, req, "my-wf")
	require.NoError(t, err)
	require.False(t, c.lim.limited(key, time.Now())) // success cleared the key
	require.Empty(t, c.lim.clear(key))               // waiters cleared too
}

// APIKeyEnvVar is resolved on the worker and injected as the configured query
// param, and the secret is never taken from the request struct.
func TestDoWebhookRequest_APIKeyAsQueryParam(t *testing.T) {
	t.Setenv("TEST_WEBHOOK_KEY", "s3cr3t")
	var gotKey string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotKey = r.URL.Query().Get("key")
		w.WriteHeader(200)
	}))
	defer srv.Close()

	c := New(nil)
	_, err := runDoWebhook(t, c, Request{
		URL:          srv.URL,
		APIKeyEnvVar: "TEST_WEBHOOK_KEY",
		APIKeyParam:  "key",
	}, "wf-1")
	require.NoError(t, err)
	require.Equal(t, "s3cr3t", gotKey)
}

// With no APIKeyParam, the resolved secret goes in the Authorization header.
func TestDoWebhookRequest_APIKeyAsBearerHeader(t *testing.T) {
	t.Setenv("TEST_WEBHOOK_KEY", "s3cr3t")
	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		w.WriteHeader(200)
	}))
	defer srv.Close()

	c := New(nil)
	_, err := runDoWebhook(t, c, Request{URL: srv.URL, APIKeyEnvVar: "TEST_WEBHOOK_KEY"}, "wf-1")
	require.NoError(t, err)
	require.Equal(t, "Bearer s3cr3t", gotAuth)
}

// A set-but-empty API key env var is a UserError (caller misconfiguration).
func TestDoWebhookRequest_MissingAPIKeyEnvVar(t *testing.T) {
	t.Setenv("TEST_WEBHOOK_KEY", "")
	c := New(nil)
	_, err := runDoWebhook(t, c, Request{URL: "https://x.test", APIKeyEnvVar: "TEST_WEBHOOK_KEY", APIKeyParam: "key"}, "wf-1")
	gotType, nonRetry := appErrType(t, err)
	require.Equal(t, ErrorUserError, gotType)
	require.True(t, nonRetry)
}
