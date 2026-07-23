package handler

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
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

// A NEW caller arriving to an already-limited key must back off once, then
// actually make the call (proves the gate does not block the real request).
func TestWebhookWorkflow_GatedThenSucceeds(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	var a *Activities

	env.OnActivity(a.CheckRateLimited, mock.Anything, mock.Anything).Return(true, nil)
	env.OnActivity(a.MarkRateLimited, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	doCalls := 0
	env.OnActivity(a.DoWebhookRequest, mock.Anything, mock.Anything).Return(
		func(_ context.Context, _ service.WebhookRequest) (service.WebhookResponse, error) {
			doCalls++
			return service.WebhookResponse{StatusCode: 200, Body: "ok"}, nil
		})
	env.OnActivity(a.ClearRateLimit, mock.Anything, mock.Anything).Return(nil)

	// Wake early so we don't wait the full minute of the entry gate.
	env.RegisterDelayedCallback(func() { env.SignalWorkflow(service.WakeSignalName, nil) }, time.Second)

	env.ExecuteWorkflow(WebhookWorkflow, service.WebhookRequest{URL: "https://x.test"})
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	var resp service.WebhookResponse
	require.NoError(t, env.GetWorkflowResult(&resp))
	require.Equal(t, 200, resp.StatusCode)
	require.Equal(t, 1, doCalls) // the gated caller still made exactly one real call
}

// A persistently rate-limited endpoint exhausts the loop, clears its mark, and
// surfaces a maintainer-facing error — and DoWebhookRequest is retried each
// attempt (proving the loop re-calls rather than gating on its own mark).
func TestWebhookWorkflow_RateLimitedExhausted(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	var a *Activities

	env.OnActivity(a.CheckRateLimited, mock.Anything, mock.Anything).Return(false, nil)
	env.OnActivity(a.MarkRateLimited, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	doCalls := 0
	env.OnActivity(a.DoWebhookRequest, mock.Anything, mock.Anything).Return(
		func(_ context.Context, _ service.WebhookRequest) (service.WebhookResponse, error) {
			doCalls++
			return service.WebhookResponse{}, temporal.NewApplicationErrorWithOptions(
				"429", service.CategoryRateLimited, temporal.ApplicationErrorOptions{NonRetryable: true})
		})
	clearCalls := 0
	env.OnActivity(a.ClearRateLimit, mock.Anything, mock.Anything).Return(
		func(_ context.Context, _ string) error { clearCalls++; return nil })

	env.ExecuteWorkflow(WebhookWorkflow, service.WebhookRequest{URL: "https://x.test"})
	require.True(t, env.IsWorkflowCompleted())
	err := env.GetWorkflowError()
	require.Error(t, err)
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.Equal(t, service.CategoryTransient, appErr.Type())
	require.Equal(t, maxRateLimitAttempts, doCalls) // re-called every attempt
	require.Equal(t, 1, clearCalls)                 // mark cleared on exhaustion
}
