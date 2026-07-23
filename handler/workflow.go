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
		// Consult the gate ONLY before the first attempt: if another caller has
		// already flagged this key, back off for a window instead of piling on.
		// After any wait (here, or after our own 429 below) we fall through and
		// actually re-call the endpoint — otherwise a solo rate-limited caller
		// would gate on its own mark forever and never re-probe.
		if attempt == 0 {
			var limited bool
			if err := workflow.ExecuteActivity(ctx, a.CheckRateLimited, key).Get(ctx, &limited); err != nil {
				return service.WebhookResponse{}, err
			}
			if limited {
				// Register as a waiter so a concurrent success can wake us early.
				if err := workflow.ExecuteActivity(ctx, a.MarkRateLimited, key, myID).Get(ctx, nil); err != nil {
					return service.WebhookResponse{}, err
				}
				waitWithWake(ctx, time.Minute, wakeCh)
			}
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
			// Record the limit (and register as a waiter), wait a window, then
			// loop back and re-call the endpoint.
			if e := workflow.ExecuteActivity(ctx, a.MarkRateLimited, key, myID).Get(ctx, nil); e != nil {
				return service.WebhookResponse{}, e
			}
			waitWithWake(ctx, time.Minute, wakeCh)
			continue
		case service.CategoryUserError:
			logger.Info("webhook failed with user-facing error", "error", err)
			return service.WebhookResponse{}, err
		default: // Transient or unknown: maintainer-facing.
			logger.Error("webhook failed with transient/maintainer error", "error", err)
			return service.WebhookResponse{}, err
		}
	}

	// Exhausted our attempts. Clear our mark so a persistent 429 does not leave
	// the key stuck-limited and poison future callers, then surface a
	// maintainer-facing error.
	_ = workflow.ExecuteActivity(ctx, a.ClearRateLimit, key).Get(ctx, nil)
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
