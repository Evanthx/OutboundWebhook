# OutboundWebhook — Temporal Nexus web-call sample


# Notes from Evan to reviewers:

- This is a Nexus workflow (a thin workflow in `httpactivity/`/`weatheractivity/`) being called by a workflow (in `caller/workflow.go`). It should be a standalone operation instead of a workflow, but I haven't moved it to that as it is not yet released code.
- `webhook/activities.go` has `DoWebhookRequest` which makes the actual webhook call. I am currently classifying errors as RateLimited, UserError, Retriable, or NonRetriable. The general idea is that ratelimiting should be handled specially (see below), UserError means not to retry but to contact the user (ie, their credenials aren't working - nothing we can do, it is just on them to fix), and retriable meaning everything else which we will retry based on the retry policy.
- `webhook/webhook.go` has the JSON block that holds everything needed to make a webhook call. I would like to use an existing standard to send the fields needed to make the call and to return the response, but didn't see one. We can use JSON or Protobuf, Protobuf has the advantage that it can handle binary data without encoding it where JSON Base64 encodes it. For now, I'm just using simple JSON and assuming no binary data.
- `webhook/ratelimiter.go` handles rate limiting. See comments at the top of that file.

A reusable `webhook` library for making rate-limit-aware outbound HTTP calls from
Temporal, modeled on [`samples-go/nexus`](https://github.com/temporalio/samples-go/tree/main/nexus).
All the logic — HTTP, error classification, and rate limiting — lives in the
library; callers make a single call and never re-implement it.

## Packages

- **`webhook/`** — the library. Two entry points:
  - `DoWebhookRequest` (activity): one HTTP attempt — resolves the API key, makes
    the call, classifies the outcome, and maintains the rate-limit cache.
  - `Execute(ctx, req)` (workflow helper): the wait/retry loop. Any workflow calls
    `webhook.Execute` in one line and gets rate-limit handling for free.
  Plus `Request`/`Response`, the error-category constants, `RateLimitKey`, and the
  in-process `limiter` (`ratelimiter.go`).
- **`httpactivity/`** — `OutboundHTTPWorkflow` (a one-line wrapper over
  `webhook.Execute`) and the `invoke-webhook` Nexus operation.
- **`weatheractivity/`** — `WeatherWorkflow` (one webhook call, then parses the JSON
  inline into a `Weather`), the `get-weather` Nexus operation, and the
  `BuildRequest`/`Parse`/`Weather`/`Input` helpers for weatherapi.com.
- **`service/`** — the shared Nexus contract names (service, endpoint, operations).
- **`caller/`** — `CallWorkflow` invokes both operations over Nexus and logs each
  JSON response; plus the caller worker and starter.
- **`handler/worker`** — the handler worker: registers both operations, both
  workflows, and one shared `webhook.New(c).DoWebhookRequest` activity (so rate
  limiting is global across both operations).

## Topology

| Role | Namespace | Task queue |
|---|---|---|
| Handler (Nexus service `outbound-webhook-service`, ops `invoke-webhook` + `get-weather`) | `webhook-handler-namespace` | `webhook-handler-task-queue` |
| Caller (`CallWorkflow`) | `webhook-caller-namespace` | `webhook-caller-task-queue` |

Linked by the Nexus endpoint `outbound-webhook-endpoint`.

## Error categories

`DoWebhookRequest` tags every failure with an `ApplicationError` Type; `Execute`
branches on it. The Type strings are defined in `webhook/webhook.go`.

| Type (`ApplicationError.Type`) | Triggers | Retryable at activity? | `Execute` handling |
|---|---|---|---|
| `RateLimited` | HTTP 429, or a live TTL-cache entry for the key | no | wait one window and retry (up to 10 attempts), woken early by a success |
| `UserError` | 400–407, 410–418, 430–499; malformed URL; missing/empty API-key env var | no | surfaced to the caller — fail fast (caller must fix) |
| `Retriable Error` | 5xx, 408, 409, 419–428, transport/timeout errors | yes | retried automatically by the activity `RetryPolicy` |
| `NonRetriable Error` | the HTTP request could not be built | no | surfaced to the caller — fail |

## API keys via environment variable

Secrets are never placed in code or in the request payload / workflow history. A
`Request` carries the **name** of an environment variable (`APIKeyEnvVar`) plus where
to inject the resolved secret (`APIKeyParam` — a query-param name, else an
`Authorization: Bearer` header). `DoWebhookRequest` resolves it with `os.Getenv`
**on the handler worker** at call time. The weather demo uses
`APIKeyEnvVar: "WEATHER_API_KEY"`, `APIKeyParam: "key"`.

## Rate limiting

The library keeps an in-process **expiring cache** of `(url, identity)` keys, with a
one-minute TTL (identity = basic-auth username, else the API-key env-var name, else
`"anon"`). `DoWebhookRequest` checks it on every attempt:

- If the key has a live entry, it returns `RateLimited` **without** making the HTTP
  call, and `Execute` waits one minute before trying again.
- If the key has no entry (none yet, or it expired), it makes the call. A **429**
  caches the key for one minute; a **2xx** clears it.

Because one live entry blocks every caller for its TTL, the endpoint is probed at
most about **once per minute** no matter how many callers are waiting.

**Early wake on success:** waiting workflows register on the key, and a call that
**succeeds** clears the entry and signals them (`rate-limit-wake`) to retry
immediately rather than sleeping out the rest of their minute.

> **Known limitation:** the cache lives in the handler worker's memory. It is not
> durable (lost on restart) and not shared across multiple handler workers. This
> keeps the sample simple; a production version would use a rate-limiter entity
> workflow or an external store (e.g. Redis with a TTL). See the comments atop
> `webhook/ratelimiter.go`.

## Running locally

Prerequisite for the weather operation: export your weatherapi.com key.
```
export WEATHER_API_KEY=<your-weatherapi.com-key>
```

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
4. Start the handler worker (needs `WEATHER_API_KEY` in its environment for `get-weather`):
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

`CallWorkflow` invokes `invoke-webhook` (a GET to
`https://webhook.site/9ed06053-f56d-4f71-8eea-07c8f01f4549` with query
`source=temporal-nexus` and header `X-Demo-Header: outbound-webhook-sample`, both
visible in the webhook.site inspector), then `get-weather` (Seattle, 5 days). Each
JSON response is logged by the **caller worker** (terminal from step 5).

## Tests

```
go test ./...
```
