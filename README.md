# OutboundWebhook — Temporal Nexus web-call sample


# Notes from Evan to reviewers:

- This is a Nexus workflow (in handler/workflow.go) being called by a workflow (in caller/workflow.go). It should be a standalone operation instead of a workflow, but I haven't moved it to that yet.
- handler/activities.go has DoWebhookRequest which makes the actual webhook call. I am currently classifying errors as RateLimited, UserError, or Transient. The general idea is that ratelimiting should be handled one way, UserError means not to retry but to contact the user (ie, their credenials aren't working - nothing we can do, it is just on them to fix), and transient meaning everything else which we will retry based on the retry policy.
- service/webhook.go has the JSON block that holds everything needed to make a webhook call. I would like to use an existing standard to send the fields needed to make the call and to return the response, but didn't see one. We can use JSON or Protobuf, Protobuf has the advantage that it can handle binary data without encoding it where JSON Base64 encodes it. For now, I'm just using simple JSON and assuming no binary data.
- handler/ratelimiter.go handles rate limiting. See comments at the top of that file.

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

The handler keeps an in-process **expiring cache** of `(url, identity)` keys, with a
one-minute TTL. The single `DoWebhookRequest` activity checks it on every attempt:

- If the key has a live entry, the activity returns `RateLimited` **without** making
  the HTTP call, and the workflow waits one minute before trying again.
- If the key has no entry (none yet, or it expired), the activity makes the call. A
  **429** caches the key for one minute; a **2xx** clears it.

Because one live entry blocks every caller for its TTL, the endpoint is probed at
most about **once per minute** no matter how many callers are waiting — when the
entry expires, whichever caller wakes next re-probes; another 429 re-caches it for
the next minute. (There's a benign race: if two callers wake at the same instant the
entry just expired, both may probe and both get a 429 — acceptable for this sample.)

**Early wake on success:** waiting workflows register on the key, and a call that
**succeeds** clears the entry and signals them (`rate-limit-wake`) to retry
immediately rather than sleeping out the rest of their minute.

> **Known limitation:** the cache lives in the handler worker's memory. It is not
> durable (lost on restart) and not shared across multiple handler workers. This
> keeps the sample simple; a production version would use a rate-limiter entity
> workflow or an external store (e.g. Redis with a TTL).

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

The starter calls `https://webhook.site/9ed06053-f56d-4f71-8eea-07c8f01f4549`
with query `source=temporal-nexus` and header `X-Demo-Header: outbound-webhook-sample`,
both visible in the webhook.site inspector.

## Tests

```
go test ./...
```
