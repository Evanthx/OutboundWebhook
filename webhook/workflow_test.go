package webhook

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
)

func TestExecute_Success(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	var c *Client

	env.OnActivity(c.DoWebhookRequest, mock.Anything, mock.Anything, mock.Anything).
		Return(Response{StatusCode: 200, Body: "ok"}, nil)

	env.ExecuteWorkflow(Execute, Request{URL: "https://x.test", Method: "GET"})
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	var resp Response
	require.NoError(t, env.GetWorkflowResult(&resp))
	require.Equal(t, 200, resp.StatusCode)
}

func TestExecute_UserErrorFailsFast(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	var c *Client

	env.OnActivity(c.DoWebhookRequest, mock.Anything, mock.Anything, mock.Anything).
		Return(Response{}, temporal.NewApplicationErrorWithOptions(
			"401", ErrorUserError, temporal.ApplicationErrorOptions{NonRetryable: true}))

	env.ExecuteWorkflow(Execute, Request{URL: "https://x.test"})
	require.True(t, env.IsWorkflowCompleted())
	err := env.GetWorkflowError()
	require.Error(t, err)
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.Equal(t, ErrorUserError, appErr.Type())
}

func TestExecute_RateLimitedThenSuccess(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	var c *Client

	call := 0
	env.OnActivity(c.DoWebhookRequest, mock.Anything, mock.Anything, mock.Anything).Return(
		func(_ context.Context, _ Request, _ string) (Response, error) {
			call++
			if call == 1 {
				return Response{}, temporal.NewApplicationErrorWithOptions(
					"429", ErrorRateLimited, temporal.ApplicationErrorOptions{NonRetryable: true})
			}
			return Response{StatusCode: 200, Body: "ok"}, nil
		})

	env.ExecuteWorkflow(Execute, Request{URL: "https://x.test"})
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	var resp Response
	require.NoError(t, env.GetWorkflowResult(&resp))
	require.Equal(t, 200, resp.StatusCode)
	require.Equal(t, 2, call)
}

// A wake signal ends the rate-limit wait early.
func TestExecute_WakeSignalEndsWaitEarly(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	var c *Client

	call := 0
	env.OnActivity(c.DoWebhookRequest, mock.Anything, mock.Anything, mock.Anything).Return(
		func(_ context.Context, _ Request, _ string) (Response, error) {
			call++
			if call == 1 {
				return Response{}, temporal.NewApplicationErrorWithOptions(
					"429", ErrorRateLimited, temporal.ApplicationErrorOptions{NonRetryable: true})
			}
			return Response{StatusCode: 200, Body: "ok"}, nil
		})

	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(WakeSignalName, nil)
	}, time.Second)

	env.ExecuteWorkflow(Execute, Request{URL: "https://x.test"})
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	var resp Response
	require.NoError(t, env.GetWorkflowResult(&resp))
	require.Equal(t, 200, resp.StatusCode)
	require.Equal(t, 2, call)
}

func TestExecute_RateLimitedExhausted(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	var c *Client

	doCalls := 0
	env.OnActivity(c.DoWebhookRequest, mock.Anything, mock.Anything, mock.Anything).Return(
		func(_ context.Context, _ Request, _ string) (Response, error) {
			doCalls++
			return Response{}, temporal.NewApplicationErrorWithOptions(
				"429", ErrorRateLimited, temporal.ApplicationErrorOptions{NonRetryable: true})
		})

	env.ExecuteWorkflow(Execute, Request{URL: "https://x.test"})
	require.True(t, env.IsWorkflowCompleted())
	err := env.GetWorkflowError()
	require.Error(t, err)
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.Equal(t, ErrorRetriable, appErr.Type())
	require.Equal(t, maxRateLimitAttempts, doCalls)
}
