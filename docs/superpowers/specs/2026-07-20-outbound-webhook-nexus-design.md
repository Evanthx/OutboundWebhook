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
- Rate-limit handling with an in-process set, a workflow Sleep loop, and signal-based early wake.
- A caller workflow in a second namespace that invokes the operation asynchronously and waits for completion.

## Module & naming

- Module path: `github.com/temporalio/outbound-webhook`
- Nexus service name: `outbound-webhook-service`
- Nexus operation name: `invoke-webhook`
- Nexus endpoint name: `outbound-webhook-endpoint`
- Signal name (early wake): `rate-limit-wake`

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
  service/webhook.go        # contracts: names, WebhookRequest, WebhookResponse, error types, signal name
  handler/
    ratelimiter.go          # in-process manager: limited-set + waiters map + worker's client
    activities.go           # DoWebhookRequest, CheckRateLimited, MarkRateLimited, ClearRateLimit
    operations.go           # Nexus operation registration
    workflow.go             # WebhookWorkflow (rate-limit + retry + wake loop)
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
| `RateLimited` | HTTP 429 (or `Retry-After`) | special | — | mark set, wait-with-wake, retry |
| `UserError` | 401, 403, 400, 404, 422 | no | end user (creds/request) | fail fast, surface to caller |
| `Transient` | 5xx, 408, network/timeout | yes | maintainer (would page) | activity RetryPolicy retries; propagate if exhausted |
| (success) | 2xx | — | — | return `WebhookResponse` |

`RateLimited` and `UserError` are marked non-retryable so control returns to the
workflow immediately. `Transient` stays retryable so the activity RetryPolicy
handles it natively; if retries are exhausted the error propagates to the
workflow as a maintainer-facing failure.

## Rate-limit manager (`handler/ratelimiter.go`) — in-process

Package singleton in the handler worker, mutex-guarded:

```go
type manager struct {
    mu      sync.Mutex
    limited map[string]bool       // key = url + "|" + identity
    waiters map[string][]string   // key -> waiting workflow IDs
    client  client.Client         // worker's client, used to send wake signals
}
```

- `key = url + "|" + identity`, where identity = Username, else APIKey, else `"anon"`.
- Reached only through activities, never from workflow code (keeps the workflow deterministic).
- Known limitation (documented in README): state is per-process — lost on worker
  restart and not shared across multiple handler workers. Acceptable for this
  single-worker demo.

Activity surface over the manager:
- `CheckRateLimited(key) bool` — is this key currently throttled?
- `MarkRateLimited(key, workflowID)` — add key to the set and enqueue the caller as a waiter.
- `ClearRateLimit(key)` — remove the key and signal every waiter on it with `rate-limit-wake`.

## `WebhookWorkflow` control loop (handler)

```
myID = workflow.GetInfo().WorkflowExecution.ID
key  = rateLimitKey(req)
for attempt := 0; attempt < maxAttempts (~10); {
    if CheckRateLimited(key):
        MarkRateLimited(key, myID)
        waitWithWake(1 min, wakeChan)   // Selector: timer vs rate-limit-wake signal
        continue                        // re-check before calling
    resp, err := DoWebhookRequest(req)  // RetryPolicy handles Transient
    switch classify(err) {
    case success:
        ClearRateLimit(key)             // remove key + wake waiters
        return resp
    case RateLimited:
        MarkRateLimited(key, myID)
        waitWithWake(1 min, wakeChan)
        continue
    case UserError:
        return err                      // non-retryable, end-user-facing
    case Transient:
        return err                      // retries exhausted, maintainer-facing
    }
}
return maintainerError("rate-limit retries exhausted")
```

`waitWithWake` implementation:

```go
func waitWithWake(ctx workflow.Context, d time.Duration, wake workflow.ReceiveChannel) {
    timerCtx, cancelTimer := workflow.WithCancel(ctx)
    defer cancelTimer()
    timer := workflow.NewTimer(timerCtx, d)
    sel := workflow.NewSelector(ctx)
    sel.AddFuture(timer, func(workflow.Future) {})
    sel.AddReceive(wake, func(c workflow.ReceiveChannel, _ bool) { c.Receive(ctx, nil) })
    sel.Select(ctx)
}
```

The 1-minute timer is the fallback; `ClearRateLimit` firing `rate-limit-wake`
wakes waiters early when a call on the same key succeeds.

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
- URL `https://webhook.site/9ed06053-f56d-4f71-8eea-07c8f01f4549`, method `GET`
- QueryParams `{"source": "temporal-nexus"}`
- Headers `{"X-Demo-Header": "outbound-webhook-sample"}`

so both the query value and header value are visible in the webhook.site inspector.

## Testing

- `WebhookWorkflow` unit tests via `testsuite.WorkflowTestSuite` with mocked activities:
  - success path
  - rate-limited-then-success (including an early wake)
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
