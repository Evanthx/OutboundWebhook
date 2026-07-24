# OutboundWebhook — Temporal Nexus web-call sample


# Notes from Evan to reviewers:

- This is a Nexus workflow (a thin workflow in `outboundhttp/`/`weather/`) being called by a workflow (in `caller/workflow.go`). It should be a standalone operation instead of a workflow, but I haven't moved it to that yet.
- `webhook/activities.go` has `DoWebhookRequest` which makes the actual webhook call. I am currently classifying errors as RateLimited, UserError, or Transient. The general idea is that ratelimiting should be handled one way, UserError means not to retry but to contact the user (ie, their credenials aren't working - nothing we can do, it is just on them to fix), and transient meaning everything else which we will retry based on the retry policy.
- `webhook/webhook.go` has the JSON block that holds everything needed to make a webhook call. I would like to use an existing standard to send the fields needed to make the call and to return the response, but didn't see one. We can use JSON or Protobuf, Protobuf has the advantage that it can handle binary data without encoding it where JSON Base64 encodes it. For now, I'm just using simple JSON and assuming no binary data.
- `webhook/ratelimiter.go` handles rate limiting. See comments at the top of that file.

A reusable `webhook` library for making rate-limit-aware outbound HTTP calls from
Temporal, modeled on [`samples-go/nexus`](https://github.com/temporalio/samples-go/tree/main/nexus).
All the logic — HTTP, error classification, and rate limiting — lives in the
library; callers make a single call and never re-implement it.

- **`webhook/`** — the library. `DoWebhookRequest` (the activity: one HTTP attempt +
  classify + rate-limit cache) and `Execute(ctx, req)` (a workflow helper: the
  wait/retry loop). Any workflow calls `webhook.Execute` in one line.
- **Handler** (`webhook-handler-namespace`): a Nexus service with two operations,
  each a thin workflow over the library —
  - `invoke-webhook` → `outboundhttp.OutboundHTTPWorkflow` (generic HTTP call).
  - `get-weather` → `weather.WeatherWorkflow` (weatherapi.com forecast; one webhook
    call, then parses the JSON inline into a `Weather` value).
  Both share one `DoWebhookRequest` activity, so rate limiting is global across them.
- **Caller** (`webhook-caller-namespace`): `CallWorkflow` invokes both operations
  over Nexus and logs each JSON response.

## Error categories

| Category | HTTP triggers | Retryable | Audience |
|---|---|---|---|
| `RateLimited` | 429 | wait & retry | — |
| `UserError` | 401, 403, 400, 404, 422, other 4xx | no | end user (fix creds/request) |
| `Transient` | 5xx, 408, network/timeout | yes | maintainer |

## API keys via environment variable

Secrets are never placed in code or in the request payload/workflow history. A
request carries the **name** of an environment variable (`APIKeyEnvVar`) plus where
to inject the resolved secret (`APIKeyParam` — a query param name, else an
`Authorization: Bearer` header). `DoWebhookRequest` resolves it with `os.Getenv`
**on the handler worker** at call time. The weather demo sets
`APIKeyEnvVar: "WEATHER_API_KEY"`, `APIKeyParam: "key"`.

## Rate limiting

The library keeps an in-process **expiring cache** of `(url, identity)` keys, with a
one-minute TTL. `DoWebhookRequest` checks it on every attempt:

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
> workflow or an external store (e.g. Redis with a TTL).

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
