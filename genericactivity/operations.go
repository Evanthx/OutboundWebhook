package genericactivity

import (
	"context"
	"fmt"

	"github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporalnexus"

	"github.com/temporalio/outbound-webhook/service"
)

// CallAPIOperation exposes CallAPIWorkflow as a single generic Nexus operation that
// can invoke any operation of any generated OpenAPI client.
var CallAPIOperation = temporalnexus.NewWorkflowRunOperation(
	service.OpCallAPI,
	CallAPIWorkflow,
	func(ctx context.Context, req GenericRequest, opts nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
		// Include the API + operation in the workflow ID so different generated
		// APIs are easy to tell apart in the Temporal UI. opts.RequestID keeps it
		// unique per invocation (and stable across Nexus start retries, for dedup).
		return client.StartWorkflowOptions{
			ID: fmt.Sprintf("callapi-%s-%s-%s", req.API, req.Operation, opts.RequestID),
		}, nil
	},
)
