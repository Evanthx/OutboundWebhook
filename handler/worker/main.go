// Command worker runs the Nexus handler worker for the outbound-webhook sample.
package main

import (
	"log"
	"os"

	"github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"github.com/temporalio/outbound-webhook/handler"
	"github.com/temporalio/outbound-webhook/options"
	"github.com/temporalio/outbound-webhook/service"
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
	if err := svc.Register(handler.InvokeWebhookOperation); err != nil {
		log.Fatalln("Unable to register operations", err)
	}
	w.RegisterNexusService(svc)

	w.RegisterWorkflow(handler.WebhookWorkflow)
	w.RegisterActivity(handler.NewActivities(c)) // registers the DoWebhookRequest activity

	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatalln("Unable to start worker", err)
	}
}
