package handler

import (
	"errors"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/temporalio/outbound-webhook/service"
)

// maxRateLimitAttempts caps how many times the workflow waits-and-retries a
// rate-limited call before giving up with a maintainer-facing error.
const maxRateLimitAttempts = 10

// WebhookWorkflow performs an outbound HTTP call via the single DoWebhookRequest
// activity, classifies failures, and handles rate limiting by waiting one window
// between attempts. The activity's TTL cache throttles all callers to about one
// call per window; a successful call wakes waiting workflows early via the
// rate-limit-wake signal so they don't sleep out the rest of their window.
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
	myID := workflow.GetInfo(ctx).WorkflowExecution.ID
	wakeCh := workflow.GetSignalChannel(ctx, service.WakeSignalName)

	var a *Activities // nil receiver: used only to reference the activity method by type

	for attempt := 0; attempt < maxRateLimitAttempts; attempt++ {
		var resp service.WebhookResponse
		err := workflow.ExecuteActivity(ctx, a.DoWebhookRequest, req, myID).Get(ctx, &resp)
		if err == nil {
			return resp, nil
		}

		switch errorCategory(err) {
		case service.CategoryRateLimited:
			// Gated by the TTL cache or freshly 429'd. Wait one window, but wake
			// early if a concurrent success on this key clears the cache. The
			// entry expires on its own, so the next attempt re-probes the endpoint.
			logger.Info("webhook is ratelimited, not making a call")
			waitWithWake(ctx, rateLimitWindow, wakeCh)
			continue
		case service.CategoryUserError:
			logger.Info("webhook failed with user-facing error", "error", err)
			return service.WebhookResponse{}, err
		default: // Transient or unknown: maintainer-facing.
			logger.Error("webhook failed with transient/maintainer error", "error", err)
			return service.WebhookResponse{}, err
		}
	}

	return service.WebhookResponse{}, temporal.NewApplicationError(
		"rate-limit retries exhausted", service.CategoryTransient)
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
	return service.CategoryTransient
}
