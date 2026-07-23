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

	env.OnActivity(a.DoWebhookRequest, mock.Anything, mock.Anything, mock.Anything).
		Return(service.WebhookResponse{StatusCode: 200, Body: "ok"}, nil)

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

	env.OnActivity(a.DoWebhookRequest, mock.Anything, mock.Anything, mock.Anything).
		Return(service.WebhookResponse{}, temporal.NewApplicationErrorWithOptions(
			"401", service.CategoryUserError, temporal.ApplicationErrorOptions{NonRetryable: true}))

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

	// First activity call is rate-limited; the retry after the wait succeeds.
	call := 0
	env.OnActivity(a.DoWebhookRequest, mock.Anything, mock.Anything, mock.Anything).Return(
		func(_ context.Context, _ service.WebhookRequest, _ string) (service.WebhookResponse, error) {
			call++
			if call == 1 {
				return service.WebhookResponse{}, temporal.NewApplicationErrorWithOptions(
					"429", service.CategoryRateLimited, temporal.ApplicationErrorOptions{NonRetryable: true})
			}
			return service.WebhookResponse{StatusCode: 200, Body: "ok"}, nil
		})

	env.ExecuteWorkflow(WebhookWorkflow, service.WebhookRequest{URL: "https://x.test"})
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	var resp service.WebhookResponse
	require.NoError(t, env.GetWorkflowResult(&resp))
	require.Equal(t, 200, resp.StatusCode)
	require.Equal(t, 2, call)
}

// A wake signal ends the rate-limit wait early: the workflow retries as soon as
// the signal arrives rather than sleeping out the full window.
func TestWebhookWorkflow_WakeSignalEndsWaitEarly(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	var a *Activities

	call := 0
	env.OnActivity(a.DoWebhookRequest, mock.Anything, mock.Anything, mock.Anything).Return(
		func(_ context.Context, _ service.WebhookRequest, _ string) (service.WebhookResponse, error) {
			call++
			if call == 1 {
				return service.WebhookResponse{}, temporal.NewApplicationErrorWithOptions(
					"429", service.CategoryRateLimited, temporal.ApplicationErrorOptions{NonRetryable: true})
			}
			return service.WebhookResponse{StatusCode: 200, Body: "ok"}, nil
		})

	// Fire the wake signal one second in — well before the one-minute window.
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

// A persistently rate-limited endpoint exhausts the loop and surfaces a
// maintainer-facing error — and the single activity is re-called every attempt.
func TestWebhookWorkflow_RateLimitedExhausted(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	var a *Activities

	doCalls := 0
	env.OnActivity(a.DoWebhookRequest, mock.Anything, mock.Anything, mock.Anything).Return(
		func(_ context.Context, _ service.WebhookRequest, _ string) (service.WebhookResponse, error) {
			doCalls++
			return service.WebhookResponse{}, temporal.NewApplicationErrorWithOptions(
				"429", service.CategoryRateLimited, temporal.ApplicationErrorOptions{NonRetryable: true})
		})

	env.ExecuteWorkflow(WebhookWorkflow, service.WebhookRequest{URL: "https://x.test"})
	require.True(t, env.IsWorkflowCompleted())
	err := env.GetWorkflowError()
	require.Error(t, err)
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.Equal(t, service.CategoryTransient, appErr.Type())
	require.Equal(t, maxRateLimitAttempts, doCalls) // re-called every attempt
}
