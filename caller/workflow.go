// Package caller holds the workflow that invokes the outbound-webhook Nexus
// operations (invoke-webhook, then get-weather) from a separate namespace,
// logging each response.
package caller

import (
	"encoding/json"

	"github.com/temporalio/outbound-webhook/kafkaactivity"
	"go.temporal.io/sdk/workflow"

	"github.com/temporalio/outbound-webhook/service"
	"github.com/temporalio/outbound-webhook/weatheractivity"
	"github.com/temporalio/outbound-webhook/webhook"
)

// TaskQueue is the caller worker's task queue.
const TaskQueue = "webhook-caller-task-queue"

// demoWebhookRequest is the generic outbound-HTTP call used by the invoke-webhook
// step: a GET to webhook.site with a query value and a header value, both visible
// in the webhook.site inspector.
var demoWebhookRequest = webhook.Request{
	URL:         "https://webhook.site/8e222a92-9597-4084-a7ec-924a78f17ec7",
	Method:      "GET",
	QueryParams: map[string]string{"source": "temporal-nexus"},
	Headers:     map[string]string{"X-Demo-Header": "outbound-webhook-sample"},
}

// CallWorkflow invokes both Nexus operations in turn — the generic webhook, then
// the weather forecast — and logs each JSON response. Both operations run in the
// handler namespace behind the Nexus endpoint.
func CallWorkflow(ctx workflow.Context) error {
	logger := workflow.GetLogger(ctx)
	c := workflow.NewNexusClient(service.EndpointName, service.ServiceName)

	// 1. Generic outbound HTTP call.
	var resp webhook.Response
	if err := c.ExecuteOperation(ctx, service.OpInvokeWebhook, demoWebhookRequest, workflow.NexusOperationOptions{}).Get(ctx, &resp); err != nil {
		return err
	}
	respJSON, _ := json.Marshal(resp)
	logger.Info("webhook response", "response", string(respJSON))

	// 2. Weather forecast (Seattle, 5 days).
	var w weatheractivity.Weather
	if err := c.ExecuteOperation(ctx, service.OpGetWeather, weatheractivity.Input{City: "Seattle", Days: 5}, workflow.NexusOperationOptions{}).Get(ctx, &w); err != nil {
		return err
	}
	wJSON, _ := json.Marshal(w)
	logger.Info("weather response", "weather", string(wJSON))

	// 3. Write the weather report to Kafka via the local Kafka REST Proxy.
	var kafkaResult kafkaactivity.Result
	if err := c.ExecuteOperation(ctx, service.OpWriteKafka,
		kafkaactivity.Input{Message: string(wJSON), Topic: "test-topic"},
		workflow.NexusOperationOptions{}).Get(ctx, &kafkaResult); err != nil {
		return err
	}
	logger.Info("kafka write result", "success", kafkaResult.Success, "error", kafkaResult.Error)

	// 3. apis.guru metrics via a generated OpenAPI client, invoked through the generic
	// reflective dispatcher — one op serves every generated API, no per-API code,
	// no API key needed.
	//var metrics genericactivity.GenericResponse
	//if err := c.ExecuteOperation(ctx, service.OpCallAPI,
	//	genericactivity.GenericRequest{API: "apisguru", Operation: "GetMetrics"},
	//	workflow.NexusOperationOptions{}).Get(ctx, &metrics); err != nil {
	//	return err
	//}
	//logger.Info("apis.guru metrics response", "status", metrics.Status, "body", metrics.Body)

	return nil
}
