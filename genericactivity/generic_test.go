package genericactivity

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"github.com/temporalio/outbound-webhook/webhook"
)

// TestCallAPI exercises the full generic path end-to-end: the reflective dispatcher
// picks the generated apis.guru client from the registry, invokes GetMetrics through
// the WebhookDoer + webhook library, and returns the raw JSON body. Run via the
// activity test environment so webhook.DoWebhookRequest has an activity context.
func TestCallAPI(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/metrics.json", r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"numAPIs":2501,"numEndpoints":106448}`))
	}))
	defer srv.Close()

	a := &Activities{wc: webhook.New(nil), baseURL: srv.URL}
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestActivityEnvironment()
	env.RegisterActivity(a.CallAPI)

	val, err := env.ExecuteActivity(a.CallAPI, GenericRequest{API: "apisguru", Operation: "GetMetrics"}, "wf-1")
	require.NoError(t, err)
	var resp GenericResponse
	require.NoError(t, val.Get(&resp))
	require.Equal(t, 200, resp.Status)
	require.JSONEq(t, `{"numAPIs":2501,"numEndpoints":106448}`, resp.Body)
}

func TestCallAPI_UnknownOperation(t *testing.T) {
	a := &Activities{wc: webhook.New(nil)}
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestActivityEnvironment()
	env.RegisterActivity(a.CallAPI)

	_, err := env.ExecuteActivity(a.CallAPI, GenericRequest{API: "apisguru", Operation: "Nope"}, "wf-1")
	require.Error(t, err)
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.Equal(t, webhook.ErrorUserError, appErr.Type())
}

func TestCallAPIWorkflow(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	var a *Activities

	env.OnActivity(a.CallAPI, mock.Anything, mock.Anything, mock.Anything).
		Return(GenericResponse{Status: 200, Body: `{"numAPIs":2501}`}, nil)

	env.ExecuteWorkflow(CallAPIWorkflow, GenericRequest{API: "apisguru", Operation: "GetMetrics"})
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	var resp GenericResponse
	require.NoError(t, env.GetWorkflowResult(&resp))
	require.Equal(t, 200, resp.Status)
	require.JSONEq(t, `{"numAPIs":2501}`, resp.Body)
}

// Exercises webhook.RunWithRateLimit's loop via the generic workflow.
func TestCallAPIWorkflow_RateLimitedThenSuccess(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	var a *Activities

	call := 0
	env.OnActivity(a.CallAPI, mock.Anything, mock.Anything, mock.Anything).Return(
		func(_ context.Context, _ GenericRequest, _ string) (GenericResponse, error) {
			call++
			if call == 1 {
				return GenericResponse{}, temporal.NewApplicationErrorWithOptions(
					"429", webhook.ErrorRateLimited, temporal.ApplicationErrorOptions{NonRetryable: true})
			}
			return GenericResponse{Status: 200, Body: `{"ok":true}`}, nil
		})

	env.ExecuteWorkflow(CallAPIWorkflow, GenericRequest{API: "apisguru", Operation: "GetMetrics"})
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	var resp GenericResponse
	require.NoError(t, env.GetWorkflowResult(&resp))
	require.Equal(t, 200, resp.Status)
	require.Equal(t, 2, call)
}
