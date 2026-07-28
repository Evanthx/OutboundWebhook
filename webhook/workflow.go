package webhook

import (
	"errors"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// maxRateLimitAttempts caps how many times Execute waits-and-retries a
// rate-limited call before giving up with a maintainer-facing error.
const maxRateLimitAttempts = 10

// Execute performs an outbound HTTP call via the single DoWebhookRequest activity,
// classifies failures, and handles rate limiting by waiting one window between
// attempts. It is a workflow helper: callers invoke it from their own (thin)
// workflow, and it runs as workflow code (durable timers, signals) because it
// receives a workflow.Context. The activity's TTL cache throttles all callers to
// about one call per window; a successful call wakes waiting workflows early via
// the rate-limit-wake signal so they don't sleep out the rest of their window.
func Execute(ctx workflow.Context, req Request) (Response, error) {
	ctx = withActivityOptions(ctx)
	logger := workflow.GetLogger(ctx)
	myID := workflow.GetInfo(ctx).WorkflowExecution.ID
	wakeCh := workflow.GetSignalChannel(ctx, WakeSignalName)

	var c *Client // nil receiver: used only to reference the activity method by type

	for attempt := 0; attempt < maxRateLimitAttempts; attempt++ {
		var resp Response
		err := workflow.ExecuteActivity(ctx, c.DoWebhookRequest, req, myID).Get(ctx, &resp)
		if err == nil {
			return resp, nil
		}

		switch errorCategory(err) {
		case ErrorRateLimited:
			// Gated by the TTL cache or freshly 429'd. Wait one window, but wake
			// early if a concurrent success on this key clears the cache. The
			// entry expires on its own, so the next attempt re-probes the endpoint.
			logger.Info("webhook is ratelimited, not making a call")
			waitWithWake(ctx, rateLimitWindow, wakeCh)
			continue
		case ErrorUserError:
			logger.Info("webhook failed with user-facing error", "error", err)
			return Response{}, err
		case ErrorNonRetriable:
			logger.Info("webhook failed with internal error", "error", err)
			return Response{}, err
		default: // Transient or unknown: maintainer-facing.
			logger.Error("webhook failed with transient/maintainer error", "error", err)
			return Response{}, err
		}
	}

	return Response{}, temporal.NewApplicationError(
		"rate-limit retries exhausted", ErrorRetriable)
}

// RunWithRateLimit runs an activity call under the library's rate-limit wait/retry
// loop, so any caller (not just Execute) gets identical rate limiting without
// reimplementing it. `run` performs one attempt: it should execute the activity
// that ultimately calls DoWebhookRequest, passing the given waiterID (this
// workflow's execution ID) so a concurrent success can wake it early. On a
// RateLimited error, RunWithRateLimit waits one window (woken early by the signal)
// and retries, up to maxRateLimitAttempts; other errors are surfaced.
func RunWithRateLimit[O any](ctx workflow.Context, run func(ctx workflow.Context, waiterID string) (O, error)) (O, error) {
	ctx = withActivityOptions(ctx)
	logger := workflow.GetLogger(ctx)
	myID := workflow.GetInfo(ctx).WorkflowExecution.ID
	wakeCh := workflow.GetSignalChannel(ctx, WakeSignalName)

	var zero O
	for attempt := 0; attempt < maxRateLimitAttempts; attempt++ {
		out, err := run(ctx, myID)
		if err == nil {
			return out, nil
		}
		if errorCategory(err) == ErrorRateLimited {
			logger.Info("call is ratelimited, waiting for the window")
			waitWithWake(ctx, rateLimitWindow, wakeCh)
			continue
		}
		// UserError / NonRetriable / Retriable (retries already exhausted) / unknown.
		logger.Info("call failed", "error", err)
		return zero, err
	}
	return zero, temporal.NewApplicationError("rate-limit retries exhausted", ErrorRetriable)
}

// withActivityOptions applies the standard activity options for webhook calls:
// a per-attempt timeout and a retry policy that retries only Retriable errors
// (RateLimited/UserError/NonRetriable are non-retryable at the activity level).
func withActivityOptions(ctx workflow.Context) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 60 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    30 * time.Second,
		},
	})
}

// waitWithWake waits up to d, but returns early if a wake signal arrives first.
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
	return ErrorRetriable
}
