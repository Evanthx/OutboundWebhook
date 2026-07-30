package weatheractivity

import (
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"

	"github.com/temporalio/outbound-webhook/webhook"
)

// WeatherWorkflow makes one call through the shared webhook library (mocked here)
// and parses the response inline into a Weather value.
func TestWeatherWorkflow(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	var c *webhook.Client

	env.OnActivity(c.DoWebhookRequest, mock.Anything, mock.Anything, mock.Anything).
		Return(webhook.Response{StatusCode: 200, Body: sampleForecastJSON}, nil)

	env.ExecuteWorkflow(WeatherWorkflow, Input{City: "Seattle", Days: 5})
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var w Weather
	require.NoError(t, env.GetWorkflowResult(&w))
	require.Equal(t, "Seattle", w.City)
	require.Len(t, w.Forecast, 2)
	require.Equal(t, "Sunny", w.Forecast[0].Condition)
}
