package weatheractivity

import (
	"go.temporal.io/sdk/workflow"

	"github.com/temporalio/outbound-webhook/webhook"
)

// WeatherWorkflow fetches a forecast: it makes a single call through the shared
// webhook library (which handles HTTP, errors, and rate limiting), then parses
// the response inline. Parse is a pure function, so it runs in workflow code
// rather than a second activity — avoiding a doubled activity cost.
func WeatherWorkflow(ctx workflow.Context, in Input) (Weather, error) {
	resp, err := webhook.Execute(ctx, BuildRequest(in.City, in.Days))
	if err != nil {
		return Weather{}, err
	}
	// The call succeeded. We can do more work with the results here
	// if we want to massage them further
	// Otherwise just parse the results into a weather struct from the HTTP response
	return Parse(resp)
}
