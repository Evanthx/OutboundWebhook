package handler

import (
	"context"

	"github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporalnexus"

	"github.com/temporalio/outbound-webhook/service"
)

// InvokeWebhookOperation exposes WebhookWorkflow as an async Nexus operation.
var InvokeWebhookOperation = temporalnexus.NewWorkflowRunOperation(
	service.OpInvokeWebhook,
	WebhookWorkflow,
	func(ctx context.Context, req service.WebhookRequest, opts nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
		// Unique per operation invocation so concurrent calls become distinct
		// handler workflows (each can independently wait on the rate-limit set).
		return client.StartWorkflowOptions{
			ID: "webhook-" + opts.RequestID,
		}, nil
	},
)
