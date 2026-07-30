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

	"github.com/temporalio/outbound-webhook/genericactivity"
	"github.com/temporalio/outbound-webhook/httpactivity"
	"github.com/temporalio/outbound-webhook/kafkaactivity"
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

	wc := webhook.New(c)

	svc := nexus.NewService(service.ServiceName)
	if err := svc.Register(
		httpactivity.InvokeWebhookOperation,
		weatheractivity.GetWeatherOperation,
		genericactivity.CallAPIOperation,
		kafkaactivity.WriteKafkaOperation,
	); err != nil {
		log.Fatalln("Unable to register operations", err)
	}
	w.RegisterNexusService(svc)

	w.RegisterWorkflow(httpactivity.OutboundHTTPWorkflow)
	w.RegisterWorkflow(weatheractivity.WeatherWorkflow)
	w.RegisterWorkflow(genericactivity.CallAPIWorkflow)
	w.RegisterWorkflow(kafkaactivity.WriteKafkaWorkflow)
	// One shared webhook library instance backs the DoWebhookRequest activity (used
	// by the webhook and weather workflows) and the generic dispatcher's WebhookDoer,
	// so rate limiting is global across every operation.
	w.RegisterActivity(wc.DoWebhookRequest)
	w.RegisterActivity(genericactivity.New(wc).CallAPI)

	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatalln("Unable to start worker", err)
	}
}
