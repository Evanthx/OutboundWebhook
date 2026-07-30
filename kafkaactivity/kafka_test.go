package kafkaactivity

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBuildRequest(t *testing.T) {
	req, err := BuildRequest("Hello from Web API!", "test-topic")
	require.NoError(t, err)
	require.Equal(t, "http://localhost:8082/topics/test-topic", req.URL)
	require.Equal(t, "POST", req.Method)
	require.Equal(t, "application/vnd.kafka.json.v2+json", req.Headers["Content-Type"])

	var payload KafkaPayload
	require.NoError(t, json.Unmarshal([]byte(req.Body), &payload))
	require.Len(t, payload.Records, 1)
	require.Equal(t, "Hello from Web API!", payload.Records[0].Value["message"])
}
