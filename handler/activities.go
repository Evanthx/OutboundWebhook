package handler

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"github.com/temporalio/outbound-webhook/service"
)

// categorize maps an HTTP status code to an error category (see service.Category*).
func categorize(status int) string {
	switch {
	case status == 429:
		return service.CategoryRateLimited
	case status == 408 || status >= 500:
		return service.CategoryTransient
	default: // all other non-2xx are treated as caller-fixable (auth, bad request, not found, ...)
		return service.CategoryUserError
	}
}

// Activities bundles the handler-side activities and the in-process rate-limit
// manager. The Temporal client is used to send wake signals to waiting workflows.
type Activities struct {
	mgr *manager
	tc  client.Client
}

// NewActivities builds the activity set. tc may be nil in unit tests that do not
// exercise ClearRateLimit's signaling.
func NewActivities(tc client.Client) *Activities {
	return &Activities{mgr: newManager(), tc: tc}
}

// DoWebhookRequest performs one HTTP attempt and returns a structured response,
// or a classified ApplicationError. RateLimited/UserError are non-retryable so
// the workflow regains control; Transient stays retryable for the activity policy.
func (a *Activities) DoWebhookRequest(ctx context.Context, req service.WebhookRequest) (service.WebhookResponse, error) {
	method := req.Method
	if method == "" {
		method = http.MethodGet
	}

	u, err := url.Parse(req.URL)
	if err != nil {
		return service.WebhookResponse{}, temporal.NewApplicationErrorWithOptions(
			fmt.Sprintf("invalid URL %q: %v", req.URL, err), service.CategoryUserError,
			temporal.ApplicationErrorOptions{NonRetryable: true})
	}
	q := u.Query()
	for k, v := range req.QueryParams {
		q.Set(k, v)
	}
	u.RawQuery = q.Encode()

	var body io.Reader
	if req.Body != "" {
		body = strings.NewReader(req.Body)
	}
	httpReq, err := http.NewRequestWithContext(ctx, method, u.String(), body)
	if err != nil {
		return service.WebhookResponse{}, temporal.NewApplicationErrorWithOptions(
			fmt.Sprintf("failed to build request: %v", err), service.CategoryUserError,
			temporal.ApplicationErrorOptions{NonRetryable: true})
	}
	for k, v := range req.Headers {
		httpReq.Header.Set(k, v)
	}
	if req.Username != "" || req.Password != "" {
		httpReq.SetBasicAuth(req.Username, req.Password)
	}
	if req.APIKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+req.APIKey)
	}

	timeout := time.Duration(req.TimeoutSecs) * time.Second
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	httpClient := &http.Client{Timeout: timeout}

	start := time.Now()
	resp, err := httpClient.Do(httpReq)
	elapsed := time.Since(start).Milliseconds()
	if err != nil {
		// Transport-level failure (DNS, connection, timeout): transient/maintainer, retryable.
		return service.WebhookResponse{}, temporal.NewApplicationError(
			fmt.Sprintf("transport error calling %s: %v", req.URL, err), service.CategoryTransient)
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(resp.Body)

	out := service.WebhookResponse{
		StatusCode:     resp.StatusCode,
		Status:         resp.Status,
		Headers:        resp.Header,
		Body:           string(respBody),
		DurationMillis: elapsed,
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return out, nil
	}

	category := categorize(resp.StatusCode)
	opts := temporal.ApplicationErrorOptions{
		Details:      []interface{}{out},
		NonRetryable: category != service.CategoryTransient,
	}
	return service.WebhookResponse{}, temporal.NewApplicationErrorWithOptions(
		fmt.Sprintf("webhook %s returned status %d", req.URL, resp.StatusCode), category, opts)
}

// CheckRateLimited reports whether the key is currently rate-limited.
func (a *Activities) CheckRateLimited(ctx context.Context, key string) (bool, error) {
	return a.mgr.isLimited(key), nil
}

// MarkRateLimited records the key as rate-limited and enqueues workflowID as a waiter.
func (a *Activities) MarkRateLimited(ctx context.Context, key, workflowID string) error {
	a.mgr.mark(key, workflowID)
	return nil
}

// ClearRateLimit removes the key from the set and wakes every waiting workflow.
func (a *Activities) ClearRateLimit(ctx context.Context, key string) error {
	waiters := a.mgr.clear(key)
	logger := activity.GetLogger(ctx)
	for _, wid := range waiters {
		// Best-effort wake; a waiter may already have completed or timed out.
		if err := a.tc.SignalWorkflow(ctx, wid, "", service.WakeSignalName, nil); err != nil {
			logger.Info("wake signal failed (waiter likely gone)", "workflowID", wid, "error", err)
		}
	}
	return nil
}
