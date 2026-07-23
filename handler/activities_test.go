package handler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"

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
	resp, err := a.DoWebhookRequest(context.Background(), service.WebhookRequest{
		URL:         srv.URL,
		Method:      "GET",
		QueryParams: map[string]string{"foo": "bar"},
		Headers:     map[string]string{"X-H": "hv"},
	})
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
		_, err := a.DoWebhookRequest(context.Background(), service.WebhookRequest{URL: srv.URL})
		gotType, gotNonRetry := appErrType(t, err)
		require.Equal(t, tc.wantType, gotType, "status %d", tc.status)
		require.Equal(t, tc.wantNonRetry, gotNonRetry, "status %d", tc.status)
		srv.Close()
	}
}
