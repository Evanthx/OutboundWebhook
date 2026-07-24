// Command starter launches CallWorkflow, which invokes both Nexus operations
// (invoke-webhook, then get-weather) and logs each response.
package main

import (
	"context"
	"log"
	"os"
	"time"

	"go.temporal.io/sdk/client"

	"github.com/temporalio/outbound-webhook/caller"
	"github.com/temporalio/outbound-webhook/options"
)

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

	wr, err := c.ExecuteWorkflow(context.Background(), client.StartWorkflowOptions{
		ID:        "outbound-webhook-caller-" + time.Now().Format("20060102150405"),
		TaskQueue: caller.TaskQueue,
	}, caller.CallWorkflow)
	if err != nil {
		log.Fatalln("Unable to execute workflow", err)
	}
	log.Println("Started workflow", "WorkflowID", wr.GetID(), "RunID", wr.GetRunID())

	if err := wr.Get(context.Background(), nil); err != nil {
		log.Fatalln("Workflow failed", err)
	}
	log.Println("Caller workflow completed; see the worker logs for the webhook and weather responses.")
}
