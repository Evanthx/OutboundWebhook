// Package outboundhttp exposes the generic webhook library as a Nexus operation:
// a thin workflow that delegates to webhook.Execute.
package httpactivity

import (
	"go.temporal.io/sdk/workflow"

	"github.com/temporalio/outbound-webhook/webhook"
)

// OutboundHTTPWorkflow makes an outbound HTTP call via the shared webhook library.
// All the logic (HTTP, error classification, rate limiting) lives in webhook.Execute.
func OutboundHTTPWorkflow(ctx workflow.Context, req webhook.Request) (webhook.Response, error) {
	return webhook.Execute(ctx, req)
}
