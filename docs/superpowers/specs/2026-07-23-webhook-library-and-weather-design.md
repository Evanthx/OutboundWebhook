# Webhook library + Weather demo (design)

Date: 2026-07-23
Status: Approved

## Purpose

Extract all webhook logic into a reusable library so any workflow can make a
rate-limit-aware outbound HTTP call in one line, without re-implementing the
logic. Then add a second Nexus operation (`weather`) that uses the library to
call weatherapi.com, demonstrating reuse. The existing webhook behavior must be
preserved byte-for-byte — this is a relocation refactor, not a redesign, plus
three genuinely new pieces (env-var API key, the weather package, the caller
driving two operations).

Guiding principle: as much logic as possible lives in the shared `webhook`
library so wrappers stay one-liners and logic is never duplicated per caller.

## Package layout

```
webhook/                 # the shared library — all webhook logic
  webhook.go             # Request, Response, category consts, RateLimitKey, WakeSignalName
  ratelimiter.go         # limiter (TTL cache + waiters) — moved as-is from handler/
  activities.go          # Client{limiter, tc}, New(tc), DoWebhookRequest activity, categorize, clearAndWake
  workflow.go            # Execute(workflow.Context, req) — the retry loop, waitWithWake, errorCategory
outboundhttp/
  operations.go          # Nexus op invoke-webhook -> OutboundHTTPWorkflow
  workflow.go            # OutboundHTTPWorkflow = return webhook.Execute(ctx, req)
weather/
  weather.go             # BuildRequest, Weather, ForecastDay, Parse
  operations.go          # Nexus op get-weather -> WeatherWorkflow
  workflow.go            # WeatherWorkflow = Execute(...) then inline Parse
service/
  service.go             # Nexus names: ServiceName, EndpointName, OpInvokeWebhook, OpGetWeather
handler/
  worker/main.go         # one Nexus service, both operations, both workflows, shared webhook.New(c).DoWebhookRequest
caller/
  workflow.go            # CallWorkflow: invoke-webhook (log), then get-weather (log)
  worker/main.go
  starter/main.go
options/cli.go           # unchanged
```

`webhook` is the only place webhook/rate-limit logic lives. `outboundhttp` and
`weather` are thin wrappers. `handler` is just wiring.

## The shared library (`webhook/`)

Moved verbatim from today's `service/webhook.go`, `handler/ratelimiter.go`,
`handler/activities.go`, `handler/workflow.go` — same code, new home. Two entry
points, matching Temporal's execution-context rules:

- `func (c *Client) DoWebhookRequest(ctx context.Context, req Request, waiterID string) (Response, error)`
  — the **activity**: one HTTP attempt. Gate on the TTL cache, make the call,
  classify (`RateLimited`/`UserError`/`Transient`), mark/clear the cache, and on
  success signal waiting workflows via the injected Temporal client
  (`clearAndWake`). This is ordinary activity code (`context.Context`) and is
  unchanged except for the API-key change below.
- `func Execute(ctx workflow.Context, req Request) (Response, error)`
  — the **workflow helper**: the current `WebhookWorkflow` loop verbatim. Calls
  the `DoWebhookRequest` activity; on `RateLimited`, `waitWithWake(rateLimitWindow)`
  (durable `workflow.Sleep` timer raced against the `rate-limit-wake` signal) and
  retries, capped at `maxRateLimitAttempts`. Because it receives a
  `workflow.Context` and runs on the workflow goroutine, `workflow.Sleep` and the
  signal work exactly as today — a library function is workflow code when it is
  passed a `workflow.Context`.

`Client` is created once per worker with `webhook.New(tc client.Client)` and
holds the process-wide `limiter`, so rate limiting is global across every caller
in the worker. `Execute` references the activity via a nil `*Client` receiver
(the method value resolves the activity name), matching the existing
`var a *Activities` pattern.

## API key via environment variable (`Request` change)

The one change to `DoWebhookRequest`'s behavior:

- Remove the plaintext `APIKey` field.
- Add `APIKeyEnvVar string` — the *name* of an env var holding the secret.
- Add `APIKeyParam string` — where to inject the resolved secret: if non-empty,
  as that query parameter (weatherapi needs `key=`); if empty, as
  `Authorization: Bearer <secret>` (today's default).

`DoWebhookRequest` resolves `os.Getenv(req.APIKeyEnvVar)` **on the worker at call
time**, so the secret never appears in the request JSON or workflow history. A
set `APIKeyEnvVar` that resolves to `""` is a `UserError` (caller misconfig).
`RateLimitKey` keys on `Username`, else `APIKeyEnvVar` (the name — never the
secret), else `"anon"`.

## `outboundhttp/` — generic webhook operation

- `OutboundHTTPWorkflow(ctx workflow.Context, req webhook.Request) (webhook.Response, error)`
  = `return webhook.Execute(ctx, req)`.
- Nexus operation `invoke-webhook` via `temporalnexus.NewWorkflowRunOperation`,
  workflow ID `"webhook-" + opts.RequestID`.

## `weather/` — weatherapi.com demo

- `type Input struct { City string; Days int }`.
- `BuildRequest(city string, days int) webhook.Request` →
  URL `https://api.weatherapi.com/v1/forecast.json`, method `GET`,
  `QueryParams{"q": city, "days": strconv.Itoa(days)}`,
  `APIKeyEnvVar: "WEATHER_API_KEY"`, `APIKeyParam: "key"`,
  `Headers{"accept": "application/json"}`.
- `type Weather struct { City string; Forecast []ForecastDay }`
  `type ForecastDay struct { Date string; MaxTempC, MinTempC float64; ChanceOfRain int; Condition string }`.
- `Parse(resp webhook.Response) (Weather, error)` — `json.Unmarshal` of
  `resp.Body` into an internal struct capturing `location.name` and
  `forecast.forecastday[].{date, day.maxtemp_c, day.mintemp_c,
  day.daily_chance_of_rain, day.condition.text}`, mapped to `Weather`.
- `WeatherWorkflow(ctx workflow.Context, in Input) (Weather, error)`:
  ```go
  resp, err := webhook.Execute(ctx, weather.BuildRequest(in.City, in.Days))
  if err != nil { return Weather{}, err }
  return weather.Parse(resp)
  ```
  Drives exactly **one** activity (the shared `DoWebhookRequest`, via `Execute`);
  `Parse` runs inline in workflow code (deterministic), avoiding a second
  activity's cost. Full 429 handling comes free from the library.
- Nexus operation `get-weather` via `NewWorkflowRunOperation`.

## Handler wiring (`handler/worker/main.go`)

Dials Temporal; builds one `nexus.NewService(service.ServiceName)` and registers
both operations (`outboundhttp` + `weather`); registers both workflows
(`OutboundHTTPWorkflow`, `WeatherWorkflow`) and the single shared activity
`webhook.New(c).DoWebhookRequest`; runs on `webhook-handler-task-queue` in
`webhook-handler-namespace`.

## Caller

`CallWorkflow(ctx workflow.Context) error` (or returns a small struct):
1. `webhook.NewNexusClient` for the endpoint/service; `ExecuteOperation(invoke-webhook, demoReq)` where `demoReq` is the webhook.site GET (`source=temporal-nexus`, header `X-Demo-Header`); await; JSON-log the `Response`.
2. `ExecuteOperation(get-weather, weather.Input{City:"Seattle", Days:5})`; await; JSON-log the `Weather`.

Starter runs `CallWorkflow` in `webhook-caller-namespace`. JSON logging uses
`json.Marshal` (deterministic) as already done in the current caller.

## Testing

- `webhook/`: limiter (TTL + waiters), `DoWebhookRequest` (success, classify
  429/401/500, gate-blocks-when-cached, 429-caches-key, success-clears) via the
  activity test env, plus a new env-var-resolution test (set `WEATHER_API_KEY`,
  httptest asserts `?key=` present and header path when `APIKeyParam` empty);
  `Execute` workflow tests (success, user-error fail-fast, rate-limited-then-
  success, wake-ends-wait-early, exhausted). Moved/adapted from current handler
  tests.
- `weather/`: `BuildRequest` field correctness; `Parse` mapping against the
  sample weatherapi JSON; `WeatherWorkflow` via the workflow test env mocking the
  `DoWebhookRequest` activity (Parse runs inline).
- `outboundhttp/`, `caller/`: build-verified (thin wrappers).

## Run

Existing Nexus setup, plus `export WEATHER_API_KEY=<key>` before the handler
worker. Endpoint now serves two operations. README updated with the weather flow.

## Behavior preservation & tradeoffs

- The webhook path (gate, HTTP, classification, TTL cache, `workflow.Sleep`
  retry loop, `rate-limit-wake` early wake, cap of 10) is unchanged — the code is
  relocated, not rewritten.
- The in-process TTL cache remains single-worker-only (not durable, not shared);
  documented as before.
- The only behavioral change is the API-key field: `APIKey` (plaintext) is
  replaced by `APIKeyEnvVar` + `APIKeyParam`. The existing caller demo sends no
  API key, so it is unaffected.
