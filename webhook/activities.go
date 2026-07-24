package webhook

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
)

// categorize maps an HTTP status code to an error category (see Category*).
func categorize(status int) string {
	switch {
	case status >= 400 && status <= 407:
		return ErrorUserError
	case status >= 410 && status <= 418:
		return ErrorUserError
	case status >= 430 && status < 500:
		return ErrorUserError

	case status == 429:
		return ErrorRateLimited
	default: // all other non-2xx are treated as caller-fixable (auth, bad request, not found, ...)
		return ErrorRetriable
	}
}

// Client is the shared webhook library instance: the single DoWebhookRequest
// activity plus the in-process TTL rate-limit cache. The Temporal client is used
// to send wake signals to waiting workflows.
type Client struct {
	lim *limiter
	tc  client.Client
}

// New builds the library with a fresh rate-limit cache. tc may be nil in unit
// tests that do not exercise the wake-signal path.
func New(tc client.Client) *Client {
	return &Client{lim: newLimiter(rateLimitWindow), tc: tc}
}

// DoWebhookRequest is the single activity behind the webhook library. It owns the
// in-process TTL rate-limit cache, so callers need only this one activity:
//
//   - If the key has a live cache entry (rate-limited within the last window), it
//     registers waiterID and returns a non-retryable RateLimited error WITHOUT
//     making the HTTP call.
//   - Otherwise it makes one HTTP attempt: 2xx clears any entry and signals the
//     key's waiters to wake early; 429 caches the key for the TTL (registering
//     waiterID); other 4xx return a non-retryable UserError; 5xx/408/transport
//     errors return a retryable Transient error.
//
// Any API key is resolved here, on the worker, from req.APIKeyEnvVar via os.Getenv
// so the secret never appears in the request payload or workflow history.
// waiterID is the calling workflow's execution ID, so a later success on the same
// key can signal it to wake before its wait elapses.
func (c *Client) DoWebhookRequest(ctx context.Context, req Request, waiterID string) (Response, error) {
	logger := activity.GetLogger(ctx)
	key := RateLimitKey(req)
	now := time.Now()

	// Gate: a live cache entry means this key was rate-limited within the last
	// window — register as a waiter and back off without making the call.
	if c.lim.limited(key, now) {
		c.lim.wait(key, waiterID)
		logger.Warn("rate limited: cache entry present, skipping call", "key", key, "waiterID", waiterID)
		return Response{}, temporal.NewApplicationErrorWithOptions(
			fmt.Sprintf("rate-limited (cached) for %s", key), ErrorRateLimited,
			temporal.ApplicationErrorOptions{NonRetryable: true})
	}

	method := req.Method
	if method == "" {
		method = http.MethodGet
	}

	u, err := url.Parse(req.URL)
	if err != nil {
		return Response{}, temporal.NewApplicationErrorWithOptions(
			fmt.Sprintf("invalid URL %q: %v", req.URL, err), ErrorUserError,
			temporal.ApplicationErrorOptions{NonRetryable: true})
	}
	q := u.Query()
	for k, v := range req.QueryParams {
		q.Set(k, v)
	}

	// Resolve the API key on the worker (never in the request payload/history).
	var bearer string
	if req.APIKeyEnvVar != "" {
		secret := os.Getenv(req.APIKeyEnvVar)
		if secret == "" {
			return Response{}, temporal.NewApplicationErrorWithOptions(
				fmt.Sprintf("API key env var %q is unset or empty", req.APIKeyEnvVar), ErrorUserError,
				temporal.ApplicationErrorOptions{NonRetryable: true})
		}
		if req.APIKeyParam != "" {
			q.Set(req.APIKeyParam, secret) // inject as a query param (e.g. "key")
		} else {
			bearer = secret // else inject as an Authorization: Bearer header below
		}
	}
	u.RawQuery = q.Encode()

	var body io.Reader
	if req.Body != "" {
		body = strings.NewReader(req.Body)
	}
	httpReq, err := http.NewRequestWithContext(ctx, method, u.String(), body)
	if err != nil {
		return Response{}, temporal.NewApplicationErrorWithOptions(
			fmt.Sprintf("failed to build request: %v", err), ErrorNonRetriable,
			temporal.ApplicationErrorOptions{NonRetryable: true})
	}
	for k, v := range req.Headers {
		httpReq.Header.Set(k, v)
	}
	if req.Username != "" || req.Password != "" {
		httpReq.SetBasicAuth(req.Username, req.Password)
	}
	if bearer != "" {
		httpReq.Header.Set("Authorization", "Bearer "+bearer)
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
		return Response{}, temporal.NewApplicationError(
			fmt.Sprintf("transport error calling %s: %v", req.URL, err), ErrorRetriable)
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(resp.Body)

	out := Response{
		StatusCode:     resp.StatusCode,
		Status:         resp.Status,
		Headers:        resp.Header,
		Body:           string(respBody),
		DurationMillis: elapsed,
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		// Success clears any cache entry for this key and wakes its waiters early.
		c.clearAndWake(ctx, key)
		return out, nil
	}

	category := categorize(resp.StatusCode)
	if category == ErrorRateLimited {
		// Cache the key so callers gate for the TTL, and register this workflow as
		// a waiter; the entry expires on its own.
		c.lim.mark(key, now, waiterID)
		logger.Warn("rate limited: endpoint returned 429, caching key",
			"key", key, "url", req.URL, "status", resp.StatusCode, "ttl", rateLimitWindow.String())
	}
	opts := temporal.ApplicationErrorOptions{
		Details:      []interface{}{out},
		NonRetryable: category != ErrorRetriable,
	}
	return Response{}, temporal.NewApplicationErrorWithOptions(
		fmt.Sprintf("webhook %s returned status %d", req.URL, resp.StatusCode), category, opts)
}

// clearAndWake removes the cache entry for key and best-effort signals every
// waiting workflow to retry immediately, rather than waiting out the TTL. It is a
// no-op when there are no waiters; signaling is skipped when no Temporal client is
// configured (e.g. in unit tests).
func (c *Client) clearAndWake(ctx context.Context, key string) {
	waiters := c.lim.clear(key)
	if len(waiters) == 0 {
		return
	}
	logger := activity.GetLogger(ctx)
	logger.Info("rate limit cleared: waking waiters", "key", key, "count", len(waiters))
	if c.tc == nil {
		return
	}
	for _, wid := range waiters {
		// Best-effort wake; a waiter may already have completed or timed out.
		if err := c.tc.SignalWorkflow(ctx, wid, "", WakeSignalName, nil); err != nil {
			logger.Info("wake signal failed (waiter likely gone)", "workflowID", wid, "error", err)
		}
	}
}
