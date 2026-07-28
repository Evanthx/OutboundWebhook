package genericactivity

import (
	"go.temporal.io/sdk/workflow"

	"github.com/temporalio/outbound-webhook/webhook"
)

// CallAPIWorkflow invokes a generated OpenAPI operation via the generic dispatcher
// (CallAPI), inside the shared rate-limit wait/retry loop. One workflow serves every
// API — the operation to call is named in the request — so there is no per-API code.
func CallAPIWorkflow(ctx workflow.Context, req GenericRequest) (GenericResponse, error) {
	var a *Activities // nil receiver: used only to reference the activity method by type
	return webhook.RunWithRateLimit(ctx, func(ctx workflow.Context, waiterID string) (GenericResponse, error) {
		var resp GenericResponse
		err := workflow.ExecuteActivity(ctx, a.CallAPI, req, waiterID).Get(ctx, &resp)
		return resp, err
	})
}
