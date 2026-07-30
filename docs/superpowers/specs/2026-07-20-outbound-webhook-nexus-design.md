# OutboundWebhook — Nexus web-call sample (design)

Date: 2026-07-20
Status: Approved

## Purpose

A standalone Go/Temporal sample demonstrating a Nexus service that makes an
outbound web (HTTP) call on behalf of a caller in a different namespace. Modeled
structurally on `samples-go/nexus`, with the "Nexus service as an integration
connector" flavor of `temporal-agent-harness/nexus`.

The sample exercises:
- A Nexus operation backed by a Temporal workflow (`temporalnexus.NewWorkflowRunOperation`).
- An activity that performs a configurable HTTP request and returns a structured response.
- Error classification into actionable categories (rate-limited / user-facing / transient-maintainer).
- Rate-limit handling with an in-process TTL (expiring) cache, a workflow wait/retry loop, and signal-based early wake on success.
- A caller workflow in a second namespace that invokes the operation asynchronously and waits for completion.

## Module & naming

- Module path: `github.com/temporalio/outbound-webhook`
- Nexus service name: `outbound-webhook-service`
- Nexus operation name: `invoke-webhook`
- Nexus endpoint name: `outbound-webhook-endpoint`
- Rate-limit cache TTL / workflow wait window: one minute
- Wake signal (early wake on success): `rate-limit-wake`

## Topology (two namespaces)

| Role | Namespace | Task queue | Runs |
|---|---|---|---|
| Handler | `webhook-handler-namespace` | `webhook-handler-task-queue` | Nexus service + `WebhookWorkflow` + activities + in-process rate-limit manager |
| Caller | `webhook-caller-namespace` | `webhook-caller-task-queue` | `CallWebhookWorkflow` |

The endpoint `outbound-webhook-endpoint` targets `webhook-handler-namespace` /
`webhook-handler-task-queue`.

## Directory layout

```
OutboundWebhook/
  go.mod  README.md
  service/webhook.go        # contracts: names, WebhookRequest, WebhookResponse, error categories, wake signal
  handler/
    ratelimiter.go          # in-process TTL rate-limit cache + waiters (unexported limiter)
    activities.go           # DoWebhookRequest — the SINGLE activity; owns the TTL cache (check + call + mark/clear + wake) + categorize
    operations.go           # Nexus operation registration
    workflow.go             # WebhookWorkflow (rate-limit wait/retry loop with early wake)
    worker/main.go
  caller/
    workflow.go             # CallWebhookWorkflow (async Nexus invoke + wait)
    worker/main.go
    starter/main.go
  options/cli.go            # client-flag parsing (lifted from the sample)
```

## Data contracts (`service/webhook.go`)

```go
type WebhookRequest struct {
    URL         string
    Method      string            // GET, POST, ...
    Headers     map[string]string
    QueryParams map[string]string
    Username    string            // basic auth
    Password    string
    APIKey      string            // sent as Authorization: Bearer <key>
    Body        string
    TimeoutSecs int               // per-attempt HTTP timeout
}

type WebhookResponse struct {
    StatusCode     int
    Status         string
    Headers        map[string][]string
    Body           string
    DurationMillis int64
}
```

## Error taxonomy

`DoWebhookRequest` performs exactly one HTTP attempt and classifies the outcome
into a `temporal.ApplicationError` whose `Type` drives downstream behavior. The
two axes from the requirements — retryable? and who must fix it? — collapse into
three actionable categories:

| Category (ApplicationError Type) | Triggers | Retryable? | Audience | Workflow action |
|---|---|---|---|---|
| `RateLimited` | HTTP 429, or a live TTL-cache entry for the key | special | — | wait one window, retry |
| `UserError` | 401, 403, 400, 404, 422 | no | end user (creds/request) | fail fast, surface to caller |
| `Transient` | 5xx, 408, network/timeout | yes | maintainer (would page) | activity RetryPolicy retries; propagate if exhausted |
| (success) | 2xx | — | — | return `WebhookResponse` |

`RateLimited` and `UserError` are marked non-retryable so control returns to the
workflow immediately. `Transient` stays retryable so the activity RetryPolicy
handles it natively; if retries are exhausted the error propagates to the
workflow as a maintainer-facing failure.

## Rate-limit cache (`handler/ratelimiter.go`) — in-process, TTL

Package-level, mutex-guarded, TTL-based expiring cache. A key is "limited" until its
entry expires (one-minute TTL); entries are evicted lazily on access. It also tracks
the workflows waiting on each key, so a successful call can wake them early.

```go
const rateLimitWindow = time.Minute

type limiter struct {
    mu      sync.Mutex
    ttl     time.Duration
    until   map[string]time.Time // key -> expiry time
    waiters map[string][]string  // key -> workflow IDs waiting to retry
}
```

- `key = url + "|" + identity`, where identity = Username, else APIKey, else `"anon"`.
- `limited(key, now) bool` (true iff a live entry exists; evicts if expired),
  `mark(key, now, waiterID)` (starts a TTL window + registers a waiter, used on 429),
  `wait(key, waiterID)` (registers a waiter without extending the window, used when
  gating a still-live entry), `clear(key) []string` (removes entry + waiters, returns
  the waiter IDs to signal).
- `now` is passed in so the cache is deterministically unit-testable; the activity
  passes `time.Now()` (fine — it's activity code, never touched by the workflow).
- The Temporal client used to send `rate-limit-wake` signals lives on `Activities`
  (`Activities{lim *limiter; tc client.Client}`), so the limiter stays pure in-memory.
- Known limitation (documented in README): state is per-process — lost on worker
  restart and not shared across multiple handler workers. Acceptable for this
  single-worker demo.

## Single activity owns the cache

There is exactly **one** activity, `DoWebhookRequest`, which owns all cache interaction:

```go
func (a *Activities) DoWebhookRequest(
    ctx context.Context, req WebhookRequest, waiterID string,
) (WebhookResponse, error)
```

Every invocation:
- If the key has a **live cache entry**, register `waiterID` and return a non-retryable
  `RateLimited` error **without** making the HTTP call (and log it).
- Otherwise make one HTTP attempt: **2xx** clears any entry and signals the key's waiters
  (`rate-limit-wake`) to wake early; **429** caches the key for the TTL (registering
  `waiterID`) and returns non-retryable `RateLimited`; other 4xx → non-retryable
  `UserError`; 5xx/408/transport → retryable `Transient`.

`waiterID` is the calling workflow's execution ID, recorded so a later success on the
same key can signal it.

## `WebhookWorkflow` control loop (handler)

The workflow runs the single activity once per iteration and reacts to the category;
all cache logic lives in the activity:

```
myID = workflow.GetInfo().WorkflowExecution.ID
for attempt := 0; attempt < maxAttempts (~10); attempt++ {
    resp, err := DoWebhookRequest(req, myID)  // one activity: cache check + call + mark/clear
    switch classify(err) {
    case success:
        return resp
    case RateLimited:                     // gated by a live cache entry, or a fresh 429
        waitWithWake(rateLimitWindow, wakeChan)  // durable timer, woken early by a success
        continue                          // next attempt re-probes (cache now likely empty)
    case UserError:
        return err                        // non-retryable, end-user-facing
    case Transient:
        return err                        // maintainer-facing
    }
}
return maintainerError("rate-limit retries exhausted")
```

`waitWithWake` races a one-window timer against the `rate-limit-wake` signal channel
via a `workflow.Selector`, cancelling the timer on exit. Because one live entry blocks
every caller for its TTL, the endpoint is probed at most about **once per window**
regardless of how many callers wait: when the entry expires, whichever caller wakes next
re-probes; another 429 re-caches it for the next window.

> **Design notes (evolution of this loop):**
> 1. *Determinism.* The cache is process-global mutable state, so it must be touched only
>    from activity code, never from the workflow — a Temporal determinism requirement.
> 2. *Single activity.* Check/mark/clear were originally three separate activities, then
>    consolidated into `DoWebhookRequest` so the common path costs one activity instead
>    of three.
> 3. *TTL + early wake.* The cache's TTL is the primary gate: entries self-expire, so
>    progress never depends on another caller's success. On top of that, a successful call
>    clears the key and signals its registered waiters (`rate-limit-wake`) so they retry
>    immediately instead of sleeping out the rest of their window. Accepted race: two
>    callers waking at the same expiry instant may both probe and both get a 429.

## `CallWebhookWorkflow` (caller) — async invoke + wait

```go
c := workflow.NewNexusClient(endpointName, service.ServiceName)
fut := c.ExecuteOperation(ctx, service.OpInvokeWebhook, req, workflow.NexusOperationOptions{})
var exec workflow.NexusOperationExecution
if err := fut.GetNexusOperationExecution().Get(ctx, &exec); err != nil { // wait for async start
    return service.WebhookResponse{}, err
}
var resp service.WebhookResponse
if err := fut.Get(ctx, &resp); err != nil {                              // wait for completion
    return service.WebhookResponse{}, err
}
return resp, nil
```

Starter seeds the demo call:
- URL `https://webhook.site/8e222a92-9597-4084-a7ec-924a78f17ec7`, method `GET`
- QueryParams `{"source": "temporal-nexus"}`
- Headers `{"X-Demo-Header": "outbound-webhook-sample"}`

so both the query value and header value are visible in the webhook.site inspector.

## Testing

- `WebhookWorkflow` unit tests via `testsuite.WorkflowTestSuite` with mocked activities:
  - success path
  - rate-limited-then-success (429, then a successful retry after the wait)
  - wake signal ends the wait early (retry fires on `rate-limit-wake`, not the full timer)
  - `UserError` fails fast (non-retryable, propagated)
- Unit test on the error-classification helper (status code -> category).

## Running

README documents:
1. `temporal server start-dev`
2. Create both namespaces.
3. `temporal operator nexus endpoint create --name outbound-webhook-endpoint --target-namespace webhook-handler-namespace --target-task-queue webhook-handler-task-queue --description-file ...`
4. Run handler worker, caller worker, then starter.

## Decisions made (not asked)

- Module path `github.com/temporalio/outbound-webhook`.
- Rate-limit retry loop cap ~10 attempts before giving up with a maintainer error.

## Known tradeoffs

- In-process rate-limit set is single-worker only (not durable, not shared). This
  is a deliberate simplification for the sample; an entity workflow or external
  store would be the production-grade alternative.
