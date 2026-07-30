package kafkaactivity

import (
	"context"

	"github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporalnexus"

	"github.com/temporalio/outbound-webhook/service"
)

// WriteKafkaOperation exposes WriteKafkaWorkflow as an async Nexus operation.
var WriteKafkaOperation = temporalnexus.NewWorkflowRunOperation(
	service.OpWriteKafka,
	WriteKafkaWorkflow,
	func(ctx context.Context, in Input, opts nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
		// Include the topic in the workflow ID so Kafka writes are easy to tell
		// apart in the Temporal UI; RequestID keeps it unique per invocation.
		return client.StartWorkflowOptions{
			ID: "kafka-" + in.Topic + "-" + opts.RequestID,
		}, nil
	},
)
