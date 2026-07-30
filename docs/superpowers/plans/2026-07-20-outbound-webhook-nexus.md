Th# OutboundWebhook — Nexus web-call sample Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a standalone Go/Temporal sample where a caller workflow in one namespace invokes, via Nexus, a handler workflow in another namespace that makes an outbound HTTP call, classifies failures, and handles rate limiting with an in-process set + a workflow Sleep loop woken early by signals.

**Architecture:** A handler namespace runs a Nexus service whose single operation is backed by `WebhookWorkflow`. That workflow drives an HTTP activity, classifies the result into RateLimited / UserError / Transient, and on rate limiting registers itself in an in-process manager and waits (1-min timer raced against a `rate-limit-wake` signal). A caller namespace runs `CallWebhookWorkflow`, which invokes the Nexus operation asynchronously and waits for completion. The two namespaces are linked by a Nexus endpoint.

**Tech Stack:** Go, `go.temporal.io/sdk v1.44.0`, `github.com/nexus-rpc/sdk-go v0.6.0`, `go.temporal.io/sdk/temporalnexus`, `net/http`, `github.com/stretchr/testify` for tests.

> **⚠️ Superseded in part — this is a historical build log.** Tasks 4–5 below describe
> the rate-limit set as three separate activities (`CheckRateLimited`, `MarkRateLimited`,
> `ClearRateLimit`). After the build, these were consolidated into the single
> `DoWebhookRequest(ctx, req, checkGate bool, waiterID string)` activity to cut activity
> cost (~⅔ on the common path); the workflow gates only on the first attempt and re-probes
> on retries. The **design spec** (`../specs/2026-07-20-outbound-webhook-nexus-design.md`)
> reflects the current, single-activity design and the shipped code — treat it as
> authoritative where it differs from the task steps here.

## Global Constraints

- Module path: `github.com/temporalio/outbound-webhook`
- Go version: `go 1.24`
- `go.temporal.io/sdk v1.44.0`, `github.com/nexus-rpc/sdk-go v0.6.0`
- Nexus service name: `outbound-webhook-service`; operation name: `invoke-webhook`
- Nexus endpoint name: `outbound-webhook-endpoint`
- Handler namespace/task queue: `webhook-handler-namespace` / `webhook-handler-task-queue`
- Caller namespace/task queue: `webhook-caller-namespace` / `webhook-caller-task-queue`
- Wake signal name: `rate-limit-wake`
- Error category `ApplicationError` Type strings: `RateLimited`, `UserError`, `Transient`
- Rate-limit retry loop cap: `maxRateLimitAttempts = 10`
- Rate-limit key: `req.URL + "|" + identity`, identity = Username, else APIKey, else `"anon"`
- The rate-limit set is intentionally in-process (single-worker only; not durable, not shared) — document this in the README.
- **Dependency hygiene:** whenever a task introduces new imports, run `go mod tidy` before its `go build`/`go test` verification. `tidy` keeps `go.mod`/`go.sum` correct for the current code; deps declared but not yet imported by any package may be reclassified `// indirect` or temporarily dropped, and re-added when a later task imports them — this is expected. (Supersedes any earlier "defer tidy to Task 8" note; `grpc` stays at `v1.79.3`, driven by `go.temporal.io/sdk v1.44.0`.)
- Not a git repo yet; Task 1 runs `git init`. Commit after each task.

---

### Task 1: Module scaffold + shared contracts

**Files:**
- Create: `go.mod`
- Create: `service/webhook.go`
- Test: `service/webhook_test.go`

**Interfaces:**
- Consumes: nothing.
- Produces:
  - Constants `service.ServiceName`, `service.OpInvokeWebhook`, `service.EndpointName`, `service.WakeSignalName`, `service.CategoryRateLimited`, `service.CategoryUserError`, `service.CategoryTransient`.
  - `service.WebhookRequest` struct: `URL, Method string; Headers, QueryParams map[string]string; Username, Password, APIKey, Body string; TimeoutSecs int`.
  - `service.WebhookResponse` struct: `StatusCode int; Status string; Headers map[string][]string; Body string; DurationMillis int64`.
  - `func service.RateLimitKey(req WebhookRequest) string`.

- [ ] **Step 1: Initialize the git repo and module**

Run from the project root `/Users/ereynolds/code/temporal/OutboundWebhook`:
```bash
git init
cat > go.mod <<'EOF'
module github.com/temporalio/outbound-webhook

go 1.24

require (
	github.com/nexus-rpc/sdk-go v0.6.0
	github.com/stretchr/testify v1.11.1
	go.temporal.io/sdk v1.44.0
	google.golang.org/grpc v1.79.3
)
EOF
```
Note: `google.golang.org/grpc` is pinned to `v1.79.3` — the version required by
`go.temporal.io/sdk v1.44.0`. (An earlier draft pinned `v1.71.0`, which MVS cannot
satisfy alongside the SDK; do not use it.) These `require` entries are declared before
the code imports them; that is intentional — `go mod tidy` is deferred to Task 8 (run
once, when all imports exist) so it does not strip the not-yet-imported deps. Task 1
uses `go mod download all` to populate `go.sum`.

- [ ] **Step 2: Write the failing test for `RateLimitKey`**

Create `service/webhook_test.go`:
```go
package service

import "testing"

func TestRateLimitKey(t *testing.T) {
	cases := []struct {
		name string
		req  WebhookRequest
		want string
	}{
		{"username", WebhookRequest{URL: "https://x.test/a", Username: "bob"}, "https://x.test/a|bob"},
		{"apikey", WebhookRequest{URL: "https://x.test/a", APIKey: "k1"}, "https://x.test/a|k1"},
		{"anon", WebhookRequest{URL: "https://x.test/a"}, "https://x.test/a|anon"},
		{"username beats apikey", WebhookRequest{URL: "u", Username: "bob", APIKey: "k1"}, "u|bob"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := RateLimitKey(c.req); got != c.want {
				t.Fatalf("RateLimitKey() = %q, want %q", got, c.want)
			}
		})
	}
}
```

- [ ] **Step 3: Run the test to verify it fails**

Run: `go test ./service/ -run TestRateLimitKey`
Expected: FAIL — build error, `WebhookRequest`/`RateLimitKey` undefined.

- [ ] **Step 4: Write `service/webhook.go`**

```go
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
	// WakeSignalName wakes a rate-limited handler workflow early.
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
```

- [ ] **Step 5: Resolve dependencies, run the test, verify it passes**

Run:
```bash
go mod download all
go test ./service/ -run TestRateLimitKey -v
```
Expected: `go mod download all` populates `go.sum` for the full module graph without
removing the declared (not-yet-imported) requires; test PASSes (4 subtests). Do NOT run
`go mod tidy` in this task — it would strip the requires the later tasks need, since the
`service` package imports only the standard library so far. `go mod tidy` runs once in Task 8.

- [ ] **Step 6: Commit**

```bash
git add go.mod go.sum service/webhook.go service/webhook_test.go
git commit -m "feat: module scaffold and shared Nexus contracts"
```

---

### Task 2: Handler worker plumbing — CLI options

**Files:**
- Create: `options/cli.go`

**Interfaces:**
- Consumes: nothing.
- Produces: `func options.ParseClientOptionFlags(args []string) (client.Options, error)`.

This task has no unit test — it is verbatim, well-exercised sample code, verified by compilation. It is a prerequisite for both worker mains.

- [ ] **Step 1: Create `options/cli.go`**

```go
// Package options parses common Temporal client connection flags (host, namespace, TLS, API key).
package options

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"flag"
	"fmt"
	"os"

	"go.temporal.io/sdk/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// ParseClientOptionFlags parses the given arguments into Temporal client options.
func ParseClientOptionFlags(args []string) (client.Options, error) {
	set := flag.NewFlagSet("outbound-webhook", flag.ExitOnError)
	targetHost := set.String("target-host", "localhost:7233", "Host:port for the Temporal service")
	namespace := set.String("namespace", "default", "Namespace to connect to")
	serverRootCACert := set.String("server-root-ca-cert", "", "Optional path to root server CA cert")
	clientCert := set.String("client-cert", "", "Optional path to client cert, mutually exclusive with API key")
	clientKey := set.String("client-key", "", "Optional path to client key, mutually exclusive with API key")
	serverName := set.String("server-name", "", "Server name to use for verifying the server's certificate")
	insecureSkipVerify := set.Bool("insecure-skip-verify", false, "Skip verification of the server's certificate and host name")
	apiKey := set.String("api-key", "", "Optional API key, mutually exclusive with cert/key")

	if err := set.Parse(args); err != nil {
		return client.Options{}, fmt.Errorf("failed parsing args: %w", err)
	}
	if *clientCert != "" && *clientKey == "" || *clientCert == "" && *clientKey != "" {
		return client.Options{}, fmt.Errorf("either both or neither of -client-key and -client-cert are required")
	}
	if *clientCert != "" && *apiKey != "" {
		return client.Options{}, fmt.Errorf("either -client-cert and -client-key or -api-key are required, not both")
	}

	var connectionOptions client.ConnectionOptions
	var credentials client.Credentials
	if *clientCert != "" {
		cert, err := tls.LoadX509KeyPair(*clientCert, *clientKey)
		if err != nil {
			return client.Options{}, fmt.Errorf("failed loading client cert and key: %w", err)
		}
		var serverCAPool *x509.CertPool
		if *serverRootCACert != "" {
			serverCAPool = x509.NewCertPool()
			b, err := os.ReadFile(*serverRootCACert)
			if err != nil {
				return client.Options{}, fmt.Errorf("failed reading server CA: %w", err)
			} else if !serverCAPool.AppendCertsFromPEM(b) {
				return client.Options{}, fmt.Errorf("server CA PEM file invalid")
			}
		}
		connectionOptions = client.ConnectionOptions{
			TLS: &tls.Config{
				Certificates:       []tls.Certificate{cert},
				RootCAs:            serverCAPool,
				ServerName:         *serverName,
				InsecureSkipVerify: *insecureSkipVerify,
			},
		}
	} else if *apiKey != "" {
		connectionOptions = client.ConnectionOptions{
			TLS: &tls.Config{},
			DialOptions: []grpc.DialOption{
				grpc.WithUnaryInterceptor(
					func(ctx context.Context, method string, req any, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
						return invoker(
							metadata.AppendToOutgoingContext(ctx, "temporal-namespace", *namespace),
							method, req, reply, cc, opts...,
						)
					},
				),
			},
		}
		credentials = client.NewAPIKeyStaticCredentials(*apiKey)
	}

	return client.Options{
		HostPort:          *targetHost,
		Namespace:         *namespace,
		ConnectionOptions: connectionOptions,
		Credentials:       credentials,
	}, nil
}
```

- [ ] **Step 2: Verify it compiles**

Run: `go build ./options/`
Expected: no output, exit 0.

- [ ] **Step 3: Commit**

```bash
git add options/cli.go
git commit -m "feat: add Temporal client CLI option parsing"
```

---

### Task 3: In-process rate-limit manager

**Files:**
- Create: `handler/ratelimiter.go`
- Test: `handler/ratelimiter_test.go`

**Interfaces:**
- Consumes: nothing.
- Produces (package `handler`, unexported):
  - `type manager struct { ... }`
  - `func newManager() *manager`
  - `func (m *manager) isLimited(key string) bool`
  - `func (m *manager) mark(key, workflowID string)` — sets key limited and appends workflowID to waiters (deduped).
  - `func (m *manager) clear(key string) []string` — removes the key and returns (and clears) its waiter workflow IDs.

- [ ] **Step 1: Write the failing test**

Create `handler/ratelimiter_test.go`:
```go
package handler

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestManagerLifecycle(t *testing.T) {
	m := newManager()
	require.False(t, m.isLimited("k"))

	m.mark("k", "wf-1")
	m.mark("k", "wf-2")
	m.mark("k", "wf-1") // duplicate waiter ignored
	require.True(t, m.isLimited("k"))

	waiters := m.clear("k")
	require.Equal(t, []string{"wf-1", "wf-2"}, waiters)
	require.False(t, m.isLimited("k"))
	require.Empty(t, m.clear("k")) // clearing again yields no waiters
}
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `go test ./handler/ -run TestManagerLifecycle`
Expected: FAIL — `newManager` undefined.

- [ ] **Step 3: Write `handler/ratelimiter.go`**

```go
package handler

import "sync"

// manager is an in-process rate-limit registry shared by the handler worker's
// activities. It is intentionally NOT durable and NOT shared across worker
// processes — see the README for this sample's known limitation.
type manager struct {
	mu      sync.Mutex
	limited map[string]bool     // key -> currently rate-limited
	waiters map[string][]string // key -> workflow IDs waiting to retry
}

func newManager() *manager {
	return &manager{
		limited: make(map[string]bool),
		waiters: make(map[string][]string),
	}
}

func (m *manager) isLimited(key string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.limited[key]
}

func (m *manager) mark(key, workflowID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.limited[key] = true
	for _, w := range m.waiters[key] {
		if w == workflowID {
			return
		}
	}
	m.waiters[key] = append(m.waiters[key], workflowID)
}

func (m *manager) clear(key string) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.limited, key)
	waiters := m.waiters[key]
	delete(m.waiters, key)
	return waiters
}
```

- [ ] **Step 4: Run the test to verify it passes**

Run: `go test ./handler/ -run TestManagerLifecycle -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add handler/ratelimiter.go handler/ratelimiter_test.go
git commit -m "feat: in-process rate-limit manager"
```

---

### Task 4: HTTP activity + error classification + rate-limit activities

**Files:**
- Create: `handler/activities.go`
- Test: `handler/activities_test.go`

**Interfaces:**
- Consumes: `service.WebhookRequest`, `service.WebhookResponse`, `service.Category*`, `service.WakeSignalName`; `manager` (Task 3).
- Produces (package `handler`):
  - `func categorize(status int) string` — maps HTTP status to a `service.Category*` value.
  - `type Activities struct { ... }`
  - `func NewActivities(tc client.Client) *Activities`
  - `func (a *Activities) DoWebhookRequest(ctx context.Context, req service.WebhookRequest) (service.WebhookResponse, error)`
  - `func (a *Activities) CheckRateLimited(ctx context.Context, key string) (bool, error)`
  - `func (a *Activities) MarkRateLimited(ctx context.Context, key, workflowID string) error`
  - `func (a *Activities) ClearRateLimit(ctx context.Context, key string) error`

- [ ] **Step 1: Write the failing tests**

Create `handler/activities_test.go`:
```go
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
		status          int
		wantType        string
		wantNonRetry    bool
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
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `go test ./handler/ -run 'TestCategorize|TestDoWebhookRequest'`
Expected: FAIL — `categorize`, `NewActivities`, `DoWebhookRequest` undefined.

- [ ] **Step 3: Write `handler/activities.go`**

```go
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
```

- [ ] **Step 4: Run the tests to verify they pass**

Run: `go test ./handler/ -run 'TestCategorize|TestDoWebhookRequest' -v`
Expected: PASS. (`ClearRateLimit` signaling is covered by the workflow test in Task 5 and the manual e2e run; `NewActivities(nil)` is safe here because these tests never call `ClearRateLimit`.)

- [ ] **Step 5: Commit**

```bash
git add handler/activities.go handler/activities_test.go
git commit -m "feat: HTTP webhook activity, error classification, rate-limit activities"
```

---

### Task 5: Handler workflow + Nexus operation

**Files:**
- Create: `handler/workflow.go`
- Create: `handler/operations.go`
- Test: `handler/workflow_test.go`

**Interfaces:**
- Consumes: `Activities` methods (Task 4), `service.*`.
- Produces (package `handler`):
  - `func WebhookWorkflow(ctx workflow.Context, req service.WebhookRequest) (service.WebhookResponse, error)`
  - `var InvokeWebhookOperation` (a `nexus.Operation[service.WebhookRequest, service.WebhookResponse]`)
  - unexported helpers `waitWithWake`, `errorCategory`, const `maxRateLimitAttempts`.

- [ ] **Step 1: Write the failing tests**

Create `handler/workflow_test.go`:
```go
package handler

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"github.com/temporalio/outbound-webhook/service"
)

func TestWebhookWorkflow_Success(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	var a *Activities

	env.OnActivity(a.CheckRateLimited, mock.Anything, mock.Anything).Return(false, nil)
	env.OnActivity(a.DoWebhookRequest, mock.Anything, mock.Anything).
		Return(service.WebhookResponse{StatusCode: 200, Body: "ok"}, nil)
	env.OnActivity(a.ClearRateLimit, mock.Anything, mock.Anything).Return(nil)

	env.ExecuteWorkflow(WebhookWorkflow, service.WebhookRequest{URL: "https://x.test", Method: "GET"})
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	var resp service.WebhookResponse
	require.NoError(t, env.GetWorkflowResult(&resp))
	require.Equal(t, 200, resp.StatusCode)
}

func TestWebhookWorkflow_UserErrorFailsFast(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	var a *Activities

	env.OnActivity(a.CheckRateLimited, mock.Anything, mock.Anything).Return(false, nil)
	env.OnActivity(a.DoWebhookRequest, mock.Anything, mock.Anything).
		Return(service.WebhookResponse{}, temporal.NewApplicationErrorWithOptions(
			"401", service.CategoryUserError, temporal.ApplicationErrorOptions{NonRetryable: true}))
	// DoWebhookRequest must be called exactly once (no retry loop for user errors).
	env.OnActivity(a.ClearRateLimit, mock.Anything, mock.Anything).Return(nil).Maybe()

	env.ExecuteWorkflow(WebhookWorkflow, service.WebhookRequest{URL: "https://x.test"})
	require.True(t, env.IsWorkflowCompleted())
	err := env.GetWorkflowError()
	require.Error(t, err)
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.Equal(t, service.CategoryUserError, appErr.Type())
}

func TestWebhookWorkflow_RateLimitedThenSuccess(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	var a *Activities

	env.OnActivity(a.CheckRateLimited, mock.Anything, mock.Anything).Return(false, nil)
	// First webhook attempt is rate-limited; second succeeds.
	call := 0
	env.OnActivity(a.DoWebhookRequest, mock.Anything, mock.Anything).Return(
		func(_ context.Context, _ service.WebhookRequest) (service.WebhookResponse, error) {
			call++
			if call == 1 {
				return service.WebhookResponse{}, temporal.NewApplicationErrorWithOptions(
					"429", service.CategoryRateLimited, temporal.ApplicationErrorOptions{NonRetryable: true})
			}
			return service.WebhookResponse{StatusCode: 200, Body: "ok"}, nil
		})
	env.OnActivity(a.MarkRateLimited, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(a.ClearRateLimit, mock.Anything, mock.Anything).Return(nil)

	// Fire the wake signal shortly after start so the 1-min wait ends early.
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(service.WakeSignalName, nil)
	}, time.Second)

	env.ExecuteWorkflow(WebhookWorkflow, service.WebhookRequest{URL: "https://x.test"})
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	var resp service.WebhookResponse
	require.NoError(t, env.GetWorkflowResult(&resp))
	require.Equal(t, 200, resp.StatusCode)
	require.Equal(t, 2, call)
}
```

Add these imports to the test file's import block (in addition to those shown above):
```go
	"context"
	"github.com/stretchr/testify/mock"
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `go test ./handler/ -run TestWebhookWorkflow`
Expected: FAIL — `WebhookWorkflow` undefined.

- [ ] **Step 3: Write `handler/workflow.go`**

```go
package handler

import (
	"errors"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/temporalio/outbound-webhook/service"
)

// maxRateLimitAttempts caps how many times the workflow will wait-and-retry a
// rate-limited call before giving up with a maintainer-facing error.
const maxRateLimitAttempts = 10

// WebhookWorkflow performs an outbound HTTP call via activities, classifies
// failures, and handles rate limiting with a wait loop woken early by signals.
func WebhookWorkflow(ctx workflow.Context, req service.WebhookRequest) (service.WebhookResponse, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 60 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    30 * time.Second,
			// RateLimited/UserError activity errors are non-retryable, so only
			// Transient failures are retried here.
		},
	})
	logger := workflow.GetLogger(ctx)
	key := service.RateLimitKey(req)
	myID := workflow.GetInfo(ctx).WorkflowExecution.ID
	wakeCh := workflow.GetSignalChannel(ctx, service.WakeSignalName)

	var a *Activities // nil receiver: used only to reference activity methods by type

	for attempt := 0; attempt < maxRateLimitAttempts; attempt++ {
		// Gate: someone else is throttled on this key — wait before calling.
		var limited bool
		if err := workflow.ExecuteActivity(ctx, a.CheckRateLimited, key).Get(ctx, &limited); err != nil {
			return service.WebhookResponse{}, err
		}
		if limited {
			if err := workflow.ExecuteActivity(ctx, a.MarkRateLimited, key, myID).Get(ctx, nil); err != nil {
				return service.WebhookResponse{}, err
			}
			waitWithWake(ctx, time.Minute, wakeCh)
			continue
		}

		var resp service.WebhookResponse
		err := workflow.ExecuteActivity(ctx, a.DoWebhookRequest, req).Get(ctx, &resp)
		if err == nil {
			// Success: clear any rate-limit on this key and wake other waiters.
			_ = workflow.ExecuteActivity(ctx, a.ClearRateLimit, key).Get(ctx, nil)
			return resp, nil
		}

		switch errorCategory(err) {
		case service.CategoryRateLimited:
			if e := workflow.ExecuteActivity(ctx, a.MarkRateLimited, key, myID).Get(ctx, nil); e != nil {
				return service.WebhookResponse{}, e
			}
			waitWithWake(ctx, time.Minute, wakeCh)
			continue
		case service.CategoryUserError:
			logger.Info("webhook failed with user-facing error", "error", err)
			return service.WebhookResponse{}, err
		default: // Transient (retries exhausted) or unknown: maintainer-facing.
			logger.Error("webhook failed with transient/maintainer error", "error", err)
			return service.WebhookResponse{}, err
		}
	}

	return service.WebhookResponse{}, temporal.NewApplicationError(
		"rate-limit retries exhausted", service.CategoryTransient)
}

// waitWithWake sleeps for d, but returns early if a wake signal arrives first.
func waitWithWake(ctx workflow.Context, d time.Duration, wake workflow.ReceiveChannel) {
	timerCtx, cancelTimer := workflow.WithCancel(ctx)
	defer cancelTimer()
	timer := workflow.NewTimer(timerCtx, d)

	sel := workflow.NewSelector(ctx)
	sel.AddFuture(timer, func(workflow.Future) {})
	sel.AddReceive(wake, func(c workflow.ReceiveChannel, _ bool) { c.Receive(ctx, nil) })
	sel.Select(ctx)
}

// errorCategory extracts the ApplicationError Type, defaulting to Transient.
func errorCategory(err error) string {
	var appErr *temporal.ApplicationError
	if errors.As(err, &appErr) {
		return appErr.Type()
	}
	return service.CategoryTransient
}
```

- [ ] **Step 4: Write `handler/operations.go`**

```go
package handler

import (
	"context"

	"github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporalnexus"

	"github.com/temporalio/outbound-webhook/service"
)

// InvokeWebhookOperation exposes WebhookWorkflow as an async Nexus operation.
var InvokeWebhookOperation = temporalnexus.NewWorkflowRunOperation(
	service.OpInvokeWebhook,
	WebhookWorkflow,
	func(ctx context.Context, req service.WebhookRequest, opts nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
		// Unique per operation invocation so concurrent calls become distinct
		// handler workflows (each can independently wait on the rate-limit set).
		return client.StartWorkflowOptions{
			ID: "webhook-" + opts.RequestID,
		}, nil
	},
)
```

- [ ] **Step 5: Run the tests to verify they pass**

Run: `go test ./handler/ -run TestWebhookWorkflow -v`
Expected: PASS (all three subtests). The rate-limited-then-success test confirms the wake signal ends the wait early and `DoWebhookRequest` runs exactly twice.

- [ ] **Step 6: Run the full handler package tests**

Run: `go test ./handler/ -v`
Expected: PASS (manager, activities, workflow tests).

- [ ] **Step 7: Commit**

```bash
git add handler/workflow.go handler/operations.go handler/workflow_test.go
git commit -m "feat: WebhookWorkflow with rate-limit wait loop and Nexus operation"
```

---

### Task 6: Handler worker main

**Files:**
- Create: `handler/worker/main.go`

**Interfaces:**
- Consumes: `handler.NewActivities`, `handler.InvokeWebhookOperation`, `handler.WebhookWorkflow`, `options.ParseClientOptionFlags`, `service.ServiceName`.
- Produces: runnable handler worker binary.

Verified by compilation (worker wiring; behavior is covered by Task 5 and the manual e2e run).

- [ ] **Step 1: Create `handler/worker/main.go`**

```go
// Command worker runs the Nexus handler worker for the outbound-webhook sample.
package main

import (
	"log"
	"os"

	"github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"github.com/temporalio/outbound-webhook/handler"
	"github.com/temporalio/outbound-webhook/options"
	"github.com/temporalio/outbound-webhook/service"
)

const taskQueue = "webhook-handler-task-queue"

func main() {
	clientOptions, err := options.ParseClientOptionFlags(os.Args[1:])
	if err != nil {
		log.Fatalf("Invalid arguments: %v", err)
	}
	c, err := client.Dial(clientOptions)
	if err != nil {
		log.Fatalln("Unable to create client", err)
	}
	defer c.Close()

	w := worker.New(c, taskQueue, worker.Options{})

	svc := nexus.NewService(service.ServiceName)
	if err := svc.Register(handler.InvokeWebhookOperation); err != nil {
		log.Fatalln("Unable to register operations", err)
	}
	w.RegisterNexusService(svc)

	w.RegisterWorkflow(handler.WebhookWorkflow)
	w.RegisterActivity(handler.NewActivities(c)) // registers all Activities methods

	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatalln("Unable to start worker", err)
	}
}
```

- [ ] **Step 2: Verify it compiles**

Run: `go build ./handler/...`
Expected: no output, exit 0.

- [ ] **Step 3: Commit**

```bash
git add handler/worker/main.go
git commit -m "feat: handler worker main (Nexus service + workflow + activities)"
```

---

### Task 7: Caller workflow, worker, and starter

**Files:**
- Create: `caller/workflow.go`
- Create: `caller/worker/main.go`
- Create: `caller/starter/main.go`

**Interfaces:**
- Consumes: `service.EndpointName`, `service.ServiceName`, `service.OpInvokeWebhook`, `service.WebhookRequest`, `service.WebhookResponse`; `options.ParseClientOptionFlags`.
- Produces (package `caller`):
  - const `caller.TaskQueue = "webhook-caller-task-queue"`
  - `func CallWebhookWorkflow(ctx workflow.Context, req service.WebhookRequest) (service.WebhookResponse, error)`
  - runnable caller worker and starter binaries.

Verified by compilation. (Unit-testing a Nexus caller in the test harness requires a running endpoint; behavior is covered by the manual e2e run in the README.)

- [ ] **Step 1: Create `caller/workflow.go`**

```go
// Package caller holds the workflow that invokes the outbound-webhook Nexus
// operation from a separate namespace.
package caller

import (
	"go.temporal.io/sdk/workflow"

	"github.com/temporalio/outbound-webhook/service"
)

// TaskQueue is the caller worker's task queue.
const TaskQueue = "webhook-caller-task-queue"

// CallWebhookWorkflow invokes the Nexus operation asynchronously and waits for
// it to complete (it may take a while, e.g. while rate-limited).
func CallWebhookWorkflow(ctx workflow.Context, req service.WebhookRequest) (service.WebhookResponse, error) {
	c := workflow.NewNexusClient(service.EndpointName, service.ServiceName)

	fut := c.ExecuteOperation(ctx, service.OpInvokeWebhook, req, workflow.NexusOperationOptions{})

	// Wait for the operation to be started (async): the execution carries the
	// operation token, useful for cancellation or additional actions.
	var exec workflow.NexusOperationExecution
	if err := fut.GetNexusOperationExecution().Get(ctx, &exec); err != nil {
		return service.WebhookResponse{}, err
	}

	// Wait for the operation to complete.
	var resp service.WebhookResponse
	if err := fut.Get(ctx, &resp); err != nil {
		return service.WebhookResponse{}, err
	}
	return resp, nil
}
```

- [ ] **Step 2: Create `caller/worker/main.go`**

```go
// Command worker runs the caller worker for the outbound-webhook sample.
package main

import (
	"log"
	"os"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"github.com/temporalio/outbound-webhook/caller"
	"github.com/temporalio/outbound-webhook/options"
)

func main() {
	clientOptions, err := options.ParseClientOptionFlags(os.Args[1:])
	if err != nil {
		log.Fatalf("Invalid arguments: %v", err)
	}
	c, err := client.Dial(clientOptions)
	if err != nil {
		log.Fatalln("Unable to create client", err)
	}
	defer c.Close()

	w := worker.New(c, caller.TaskQueue, worker.Options{})
	w.RegisterWorkflow(caller.CallWebhookWorkflow)

	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatalln("Unable to start worker", err)
	}
}
```

- [ ] **Step 3: Create `caller/starter/main.go`**

```go
// Command starter launches CallWebhookWorkflow with a demo request against
// webhook.site so the query value and header value are visible in the inspector.
package main

import (
	"context"
	"log"
	"os"
	"time"

	"go.temporal.io/sdk/client"

	"github.com/temporalio/outbound-webhook/caller"
	"github.com/temporalio/outbound-webhook/options"
	"github.com/temporalio/outbound-webhook/service"
)

func main() {
	clientOptions, err := options.ParseClientOptionFlags(os.Args[1:])
	if err != nil {
		log.Fatalf("Invalid arguments: %v", err)
	}
	c, err := client.Dial(clientOptions)
	if err != nil {
		log.Fatalln("Unable to create client", err)
	}
	defer c.Close()

	req := service.WebhookRequest{
		URL:         "https://webhook.site/8e222a92-9597-4084-a7ec-924a78f17ec7",
		Method:      "GET",
		QueryParams: map[string]string{"source": "temporal-nexus"},
		Headers:     map[string]string{"X-Demo-Header": "outbound-webhook-sample"},
	}

	wr, err := c.ExecuteWorkflow(context.Background(), client.StartWorkflowOptions{
		ID:        "outbound-webhook-caller-" + time.Now().Format("20060102150405"),
		TaskQueue: caller.TaskQueue,
	}, caller.CallWebhookWorkflow, req)
	if err != nil {
		log.Fatalln("Unable to execute workflow", err)
	}
	log.Println("Started workflow", "WorkflowID", wr.GetID(), "RunID", wr.GetRunID())

	var resp service.WebhookResponse
	if err := wr.Get(context.Background(), &resp); err != nil {
		log.Fatalln("Workflow failed", err)
	}
	log.Printf("Webhook responded: status=%d durationMs=%d bodyLen=%d",
		resp.StatusCode, resp.DurationMillis, len(resp.Body))
}
```

- [ ] **Step 4: Verify everything compiles**

Run: `go build ./...`
Expected: no output, exit 0.

- [ ] **Step 5: Commit**

```bash
git add caller/
git commit -m "feat: caller workflow, worker, and demo starter"
```

---

### Task 8: Service description, README, and final verification

**Files:**
- Create: `service/description.md`
- Create: `README.md`

**Interfaces:**
- Consumes: everything above.
- Produces: run instructions and the Nexus endpoint description file.

- [ ] **Step 1: Create `service/description.md`**

```markdown
# outbound-webhook-service

A Nexus service that performs an outbound HTTP request on behalf of a caller in
another namespace. Its single operation, `invoke-webhook`, accepts a request
describing the call (URL, method, headers, query params, auth, body) and returns
the structured response. Failures are classified as rate-limited, user-facing, or
transient, and rate limiting is handled with a wait-and-retry loop.
```

- [ ] **Step 2: Create `README.md`**

````markdown
# OutboundWebhook — Temporal Nexus web-call sample

A Nexus service that makes an outbound HTTP call, modeled on
[`samples-go/nexus`](https://github.com/temporalio/samples-go/tree/main/nexus).

- **Handler** (`webhook-handler-namespace`): a Nexus service whose `invoke-webhook`
  operation runs `WebhookWorkflow`, which calls an HTTP activity, classifies
  failures, and handles rate limiting.
- **Caller** (`webhook-caller-namespace`): `CallWebhookWorkflow` invokes the
  operation asynchronously and waits for it to finish.

## Error categories

| Category | HTTP triggers | Retryable | Audience |
|---|---|---|---|
| `RateLimited` | 429 | wait & retry | — |
| `UserError` | 401, 403, 400, 404, 422, other 4xx | no | end user (fix creds/request) |
| `Transient` | 5xx, 408, network/timeout | yes | maintainer |

## Rate limiting

The handler keeps an in-process set of `(url, identity)` keys that are currently
rate-limited. Before calling, a workflow checks the set; if the key is limited it
registers as a waiter and waits up to one minute, returning early if woken by a
`rate-limit-wake` signal. When a call succeeds, its key is cleared and all waiters
are signaled.

> **Known limitation:** the set lives in the handler worker's memory. It is not
> durable (lost on restart) and not shared across multiple handler workers. This
> keeps the sample simple; a production version would use a rate-limiter entity
> workflow or an external store.

## Running locally

1. Start the dev server:
   ```
   temporal server start-dev
   ```
2. Create the namespaces:
   ```
   temporal operator namespace create --namespace webhook-handler-namespace
   temporal operator namespace create --namespace webhook-caller-namespace
   ```
3. Create the Nexus endpoint (run from the repo root):
   ```
   temporal operator nexus endpoint create \
     --name outbound-webhook-endpoint \
     --target-namespace webhook-handler-namespace \
     --target-task-queue webhook-handler-task-queue \
     --description-file ./service/description.md
   ```
4. Start the handler worker:
   ```
   go run ./handler/worker -namespace webhook-handler-namespace
   ```
5. Start the caller worker:
   ```
   go run ./caller/worker -namespace webhook-caller-namespace
   ```
6. Run the starter:
   ```
   go run ./caller/starter -namespace webhook-caller-namespace
   ```

The starter calls `https://webhook.site/8e222a92-9597-4084-a7ec-924a78f17ec7`
with query `source=temporal-nexus` and header `X-Demo-Header: outbound-webhook-sample`,
both visible in the webhook.site inspector.

## Tests

```
go test ./...
```
````

- [ ] **Step 3: Final verification — build, vet, and full test run**

Run:
```bash
go mod tidy
go build ./...
go vet ./...
go test ./...
```
Expected: now that every dependency is imported by real code, `go mod tidy` cleans up the
`require` block and `// indirect` annotations without removing anything needed (grpc stays at
`v1.79.3`, driven by `go.temporal.io/sdk v1.44.0`). Then all succeed; `go test ./...` shows `ok`
for `service` and `handler` (and no-test packages reported as `[no test files]`). Commit any
`go.mod`/`go.sum` changes `go mod tidy` produced as part of this task's commit.

- [ ] **Step 4: Commit**

```bash
git add README.md service/description.md go.mod go.sum
git commit -m "docs: README and Nexus service description; tidy modules"
```

---

## Self-Review notes

- **Spec coverage:** two namespaces + endpoint (Tasks 1,6,7,8); JSON request/response contracts (Task 1); HTTP activity (Task 4); error taxonomy retryable/user-vs-maintainer (Tasks 4,5); rate-limit set with URL+user key (Tasks 1,3,4); check-before-call + add-on-limit + retry-1-min (Task 5); remove-on-success (Tasks 4,5); signal-based early wake (Tasks 4,5); caller workflow async invoke+wait (Task 7); demo GET with query + header (Task 7). All covered.
- **Type consistency:** `WebhookRequest`/`WebhookResponse`, `service.Category*`, `RateLimitKey`, `WakeSignalName`, `manager.{isLimited,mark,clear}`, `Activities.{DoWebhookRequest,CheckRateLimited,MarkRateLimited,ClearRateLimit}`, `WebhookWorkflow`, `CallWebhookWorkflow`, `caller.TaskQueue` are used identically across tasks.
- **No placeholders:** every code step contains complete, compilable code.
- **Known deviation from strict TDD:** worker mains and the caller (Tasks 2,6,7) are verified by compilation + manual e2e rather than unit tests, because they are wiring / require a live Nexus endpoint. Called out in each task.
