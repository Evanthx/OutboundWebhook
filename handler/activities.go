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

// Activities is the single webhook activity plus the in-process TTL rate-limit
// cache. The Temporal client is used to send wake signals to waiting workflows.
type Activities struct {
	lim *limiter
	tc  client.Client
}

// NewActivities builds the activity set with a fresh rate-limit cache. tc may be
// nil in unit tests that do not exercise the wake-signal path.
func NewActivities(tc client.Client) *Activities {
	return &Activities{lim: newLimiter(rateLimitWindow), tc: tc}
}

// DoWebhookRequest is the single activity behind the Nexus operation. It owns the
// in-process TTL rate-limit cache, so the workflow needs only this one activity:
//
//   - If the key has a live cache entry (rate-limited within the last window), it
//     registers waiterID and returns a non-retryable RateLimited error WITHOUT
//     making the HTTP call.
//   - Otherwise it makes one HTTP attempt: 2xx clears any entry and signals the
//     key's waiters to wake early; 429 caches the key for the TTL (registering
//     waiterID); other 4xx return a non-retryable UserError; 5xx/408/transport
//     errors return a retryable Transient error.
//
// The cache entry expires on its own, so the next attempt (after the workflow's
// wait) re-probes the endpoint — throttling all callers to about one call per
// window. waiterID is the calling workflow's execution ID, so a later success on
// the same key can signal it to wake before its wait elapses.
func (a *Activities) DoWebhookRequest(ctx context.Context, req service.WebhookRequest, waiterID string) (service.WebhookResponse, error) {
	logger := activity.GetLogger(ctx)
	key := service.RateLimitKey(req)
	now := time.Now()

	// Gate: a live cache entry means this key was rate-limited within the last
	// window — register as a waiter and back off without making the call.
	if a.lim.limited(key, now) {
		a.lim.wait(key, waiterID)
		logger.Warn("rate limited: cache entry present, skipping call", "key", key, "waiterID", waiterID)
		return service.WebhookResponse{}, temporal.NewApplicationErrorWithOptions(
			fmt.Sprintf("rate-limited (cached) for %s", key), service.CategoryRateLimited,
			temporal.ApplicationErrorOptions{NonRetryable: true})
	}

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
		// Success clears any cache entry for this key and wakes its waiters early.
		a.clearAndWake(ctx, key)
		return out, nil
	}

	category := categorize(resp.StatusCode)
	if category == service.CategoryRateLimited {
		// Cache the key so callers gate for the TTL, and register this workflow as
		// a waiter; the entry expires on its own.
		a.lim.mark(key, now, waiterID)
		logger.Warn("rate limited: endpoint returned 429, caching key",
			"key", key, "url", req.URL, "status", resp.StatusCode, "ttl", rateLimitWindow.String())
	}
	opts := temporal.ApplicationErrorOptions{
		Details:      []interface{}{out},
		NonRetryable: category != service.CategoryTransient,
	}
	return service.WebhookResponse{}, temporal.NewApplicationErrorWithOptions(
		fmt.Sprintf("webhook %s returned status %d", req.URL, resp.StatusCode), category, opts)
}

// clearAndWake removes the cache entry for key and best-effort signals every
// waiting workflow to retry immediately, rather than waiting out the TTL. It is a
// no-op when there are no waiters; signaling is skipped when no Temporal client is
// configured (e.g. in unit tests).
func (a *Activities) clearAndWake(ctx context.Context, key string) {
	waiters := a.lim.clear(key)
	if len(waiters) == 0 {
		return
	}
	logger := activity.GetLogger(ctx)
	logger.Info("rate limit cleared: waking waiters", "key", key, "count", len(waiters))
	if a.tc == nil {
		return
	}
	for _, wid := range waiters {
		// Best-effort wake; a waiter may already have completed or timed out.
		if err := a.tc.SignalWorkflow(ctx, wid, "", service.WakeSignalName, nil); err != nil {
			logger.Info("wake signal failed (waiter likely gone)", "workflowID", wid, "error", err)
		}
	}
}
