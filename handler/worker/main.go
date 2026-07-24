// Command worker runs the Nexus handler worker for the outbound-webhook sample.
// It hosts both operations (invoke-webhook and get-weather); both are thin
// workflows over the shared webhook library, which provides the single
// DoWebhookRequest activity they share.
package main

import (
	"log"
	"os"

	"github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"github.com/temporalio/outbound-webhook/httpactivity"
	"github.com/temporalio/outbound-webhook/options"
	"github.com/temporalio/outbound-webhook/service"
	"github.com/temporalio/outbound-webhook/weatheractivity"
	"github.com/temporalio/outbound-webhook/webhook"
)

const taskQueue = "webhook-handler-task-queue"

func main() {
	clientOptions, err := options.ParseClientOptionFlags(os.Args[1:])
	if err != nil {
		log.Fatalf("Invalid arguments: %v", err)
	}
	c, err := client.Dial(clientOptions)
	if err != nil {
		log.Fatalln("Unable to create client", err)
	}
	defer c.Close()

	w := worker.New(c, taskQueue, worker.Options{})

	svc := nexus.NewService(service.ServiceName)
	if err := svc.Register(httpactivity.InvokeWebhookOperation, weatheractivity.GetWeatherOperation); err != nil {
		log.Fatalln("Unable to register operations", err)
	}
	w.RegisterNexusService(svc)

	w.RegisterWorkflow(httpactivity.OutboundHTTPWorkflow)
	w.RegisterWorkflow(weatheractivity.WeatherWorkflow)
	// One shared webhook library instance provides the single DoWebhookRequest
	// activity used by both workflows (so rate limiting is global across them).
	w.RegisterActivity(webhook.New(c).DoWebhookRequest)

	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatalln("Unable to start worker", err)
	}
}
