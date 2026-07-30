package kafkaactivity

import (
	"go.temporal.io/sdk/workflow"

	"github.com/temporalio/outbound-webhook/webhook"
)

// WriteKafkaWorkflow publishes a message to Kafka via the shared webhook library
// (which handles HTTP, error classification, and rate limiting). It reports the
// outcome as a Result — success, or failure with a reason — rather than returning
// an error, so callers get a clear result value.
func WriteKafkaWorkflow(ctx workflow.Context, in Input) (Result, error) {
	req, err := BuildRequest(in.Message, in.Topic)
	if err != nil {
		return Result{Success: false, Error: err.Error()}, nil
	}
	if _, err := webhook.Execute(ctx, req); err != nil {
		return Result{Success: false, Error: err.Error()}, nil
	}
	return Result{Success: true}, nil
}
