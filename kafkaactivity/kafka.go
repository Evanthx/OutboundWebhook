// Package kafkaactivity is a thin wrapper over the webhook library that writes a
// message to a local Kafka REST Proxy. It builds the webhook Request; all HTTP,
// error-classification, and rate-limit logic lives in the shared webhook library.
package kafkaactivity

import (
	"encoding/json"
	"fmt"

	"github.com/temporalio/outbound-webhook/webhook"
)

// kafkaProxyBaseURL is the base URL of the local Kafka REST Proxy.
const kafkaProxyBaseURL = "http://localhost:8082"

// Input is a message to publish and the topic to publish it to.
type Input struct {
	Message string
	Topic   string
}

// Result reports whether the publish succeeded, with a reason when it did not.
type Result struct {
	Success bool
	Error   string
}

// KafkaRecord represents the record structure expected by the Kafka REST Proxy.
type KafkaRecord struct {
	Value map[string]string `json:"value"`
}

// KafkaPayload is the top-level JSON body for the Kafka REST Proxy.
type KafkaPayload struct {
	Records []KafkaRecord `json:"records"`
}

// BuildRequest builds the webhook Request that POSTs message to topic via the
// Kafka REST Proxy (Content-Type application/vnd.kafka.json.v2+json).
func BuildRequest(message, topic string) (webhook.Request, error) {
	payload := KafkaPayload{
		Records: []KafkaRecord{
			{Value: map[string]string{"message": message}},
		},
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return webhook.Request{}, fmt.Errorf("failed to marshal kafka payload: %w", err)
	}
	return webhook.Request{
		URL:     fmt.Sprintf("%s/topics/%s", kafkaProxyBaseURL, topic),
		Method:  "POST",
		Headers: map[string]string{"Content-Type": "application/vnd.kafka.json.v2+json"},
		Body:    string(bodyBytes),
	}, nil
}
