package kafkaactivity

import (
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"github.com/temporalio/outbound-webhook/webhook"
)

// A successful webhook call yields Result{Success: true}.
func TestWriteKafkaWorkflow_Success(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	var c *webhook.Client

	env.OnActivity(c.DoWebhookRequest, mock.Anything, mock.Anything, mock.Anything).
		Return(webhook.Response{StatusCode: 200, Body: `{"offsets":[{"partition":0,"offset":1}]}`}, nil)

	env.ExecuteWorkflow(WriteKafkaWorkflow, Input{Message: "hi", Topic: "test-topic"})
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var res Result
	require.NoError(t, env.GetWorkflowResult(&res))
	require.True(t, res.Success)
	require.Empty(t, res.Error)
}

// A webhook error is captured as Result{Success: false} with the reason — the
// workflow itself still completes without error.
func TestWriteKafkaWorkflow_Failure(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	var c *webhook.Client

	env.OnActivity(c.DoWebhookRequest, mock.Anything, mock.Anything, mock.Anything).
		Return(webhook.Response{}, temporal.NewApplicationErrorWithOptions(
			"kafka proxy returned status 422", webhook.ErrorUserError,
			temporal.ApplicationErrorOptions{NonRetryable: true}))

	env.ExecuteWorkflow(WriteKafkaWorkflow, Input{Message: "hi", Topic: "test-topic"})
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var res Result
	require.NoError(t, env.GetWorkflowResult(&res))
	require.False(t, res.Success)
	require.NotEmpty(t, res.Error)
}
