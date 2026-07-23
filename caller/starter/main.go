// Command starter launches CallWebhookWorkflow with a demo request against
// webhook.site so the query value and header value are visible in the inspector.
package main

import (
	"context"
	"log"
	"os"
	"time"

	"go.temporal.io/sdk/client"

	"github.com/temporalio/outbound-webhook/caller"
	"github.com/temporalio/outbound-webhook/options"
	"github.com/temporalio/outbound-webhook/service"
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

	req := service.WebhookRequest{
		URL:         "https://webhook.site/9ed06053-f56d-4f71-8eea-07c8f01f4549",
		Method:      "GET",
		QueryParams: map[string]string{"source": "temporal-nexus"},
		Headers:     map[string]string{"X-Demo-Header": "outbound-webhook-sample"},
	}

	wr, err := c.ExecuteWorkflow(context.Background(), client.StartWorkflowOptions{
		ID:        "outbound-webhook-caller-" + time.Now().Format("20060102150405"),
		TaskQueue: caller.TaskQueue,
	}, caller.CallWebhookWorkflow, req)
	if err != nil {
		log.Fatalln("Unable to execute workflow", err)
	}
	log.Println("Started workflow", "WorkflowID", wr.GetID(), "RunID", wr.GetRunID())

	var resp service.WebhookResponse
	if err := wr.Get(context.Background(), &resp); err != nil {
		log.Fatalln("Workflow failed", err)
	}
	log.Printf("Webhook responded: status=%d durationMs=%d bodyLen=%d",
		resp.StatusCode, resp.DurationMillis, len(resp.Body))
}
