package weatheractivity

import (
	"context"

	"github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporalnexus"

	"github.com/temporalio/outbound-webhook/service"
)

// GetWeatherOperation exposes WeatherWorkflow as an async Nexus operation.
var GetWeatherOperation = temporalnexus.NewWorkflowRunOperation(
	service.OpGetWeather,
	WeatherWorkflow,
	func(ctx context.Context, in Input, opts nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
		return client.StartWorkflowOptions{
			ID: "weather-" + opts.RequestID,
		}, nil
	},
)
