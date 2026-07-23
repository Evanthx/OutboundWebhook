// Package caller holds the workflow that invokes the outbound-webhook Nexus
// operation from a separate namespace.
package caller

import (
	"encoding/json"

	"go.temporal.io/sdk/workflow"

	"github.com/temporalio/outbound-webhook/service"
)

// TaskQueue is the caller worker's task queue.
const TaskQueue = "webhook-caller-task-queue"

// CallWebhookWorkflow invokes the Nexus operation asynchronously and waits for
// it to complete (it may take a while, e.g. while rate-limited).
func CallWebhookWorkflow(ctx workflow.Context, req service.WebhookRequest) (service.WebhookResponse, error) {
	c := workflow.NewNexusClient(service.EndpointName, service.ServiceName)

	fut := c.ExecuteOperation(ctx, service.OpInvokeWebhook, req, workflow.NexusOperationOptions{})

	// Wait for the operation to be started (async): the execution carries the
	// operation token, useful for cancellation or additional actions.
	var exec workflow.NexusOperationExecution
	if err := fut.GetNexusOperationExecution().Get(ctx, &exec); err != nil {
		return service.WebhookResponse{}, err
	}

	// Wait for the operation to complete.
	var resp service.WebhookResponse
	if err := fut.Get(ctx, &resp); err != nil {
		return service.WebhookResponse{}, err
	}

	// Serialize and log the response (json.Marshal is deterministic, so it's
	// safe to call from workflow code).
	respJSON, err := json.Marshal(resp)
	if err != nil {
		return service.WebhookResponse{}, err
	}
	workflow.GetLogger(ctx).Info("webhook response", "response", string(respJSON))

	return resp, nil
}
