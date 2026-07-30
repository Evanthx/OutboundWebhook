// Package service holds the shared Nexus contract names for the outbound-webhook
// sample: the service, endpoint, and operation names used by both the handler
// (which registers the operations) and the caller (which invokes them).
package service

const (
	// ServiceName is the Nexus service name exposed by the handler.
	ServiceName = "outbound-webhook-service"
	// EndpointName is the Nexus endpoint linking the caller namespace to the handler.
	EndpointName = "outbound-webhook-endpoint"

	// OpInvokeWebhook performs a generic outbound HTTP call.
	OpInvokeWebhook = "invoke-webhook"
	// OpGetWeather fetches a weather forecast from weatherapi.com.
	OpGetWeather = "get-weather"
	// OpCallAPI invokes any operation of any generated OpenAPI client via the generic
	// reflective dispatcher — one operation serves every generated API.
	OpCallAPI = "call-api"
	// OpWriteKafka publishes a message to a Kafka topic via the local Kafka REST Proxy.
	OpWriteKafka = "write-kafka"
)
