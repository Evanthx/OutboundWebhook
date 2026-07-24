package httpactivity

import (
	"context"

	"github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporalnexus"

	"github.com/temporalio/outbound-webhook/service"
	"github.com/temporalio/outbound-webhook/webhook"
)

// InvokeWebhookOperation exposes OutboundHTTPWorkflow as an async Nexus operation.
var InvokeWebhookOperation = temporalnexus.NewWorkflowRunOperation(
	service.OpInvokeWebhook,
	OutboundHTTPWorkflow,
	func(ctx context.Context, req webhook.Request, opts nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
		// Unique per operation invocation so concurrent calls become distinct
		// handler workflows (each can independently wait on the rate-limit cache).
		return client.StartWorkflowOptions{
			ID: "webhook-" + opts.RequestID,
		}, nil
	},
)
