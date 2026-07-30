package weatheractivity

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/temporalio/outbound-webhook/webhook"
)

// sampleForecastJSON is a trimmed weatherapi.com forecast response (two days).
const sampleForecastJSON = `{
  "location": {"name": "Seattle", "region": "Washington"},
  "forecast": {
    "forecastday": [
      {"date": "2026-07-23", "day": {
        "maxtemp_c": 27, "mintemp_c": 15.9, "daily_chance_of_rain": 17,
        "condition": {"text": "Sunny"}}},
      {"date": "2026-07-24", "day": {
        "maxtemp_c": 29.8, "mintemp_c": 13.5, "daily_chance_of_rain": 4,
        "condition": {"text": "Partly cloudy"}}}
    ]
  }
}`

func TestBuildRequest(t *testing.T) {
	req := BuildRequest("Seattle", 5)
	require.Equal(t, "https://api.weatherapi.com/v1/forecast.json", req.URL)
	require.Equal(t, "GET", req.Method)
	require.Equal(t, "Seattle", req.QueryParams["q"])
	require.Equal(t, "5", req.QueryParams["days"])
	require.Equal(t, "WEATHER_API_KEY", req.APIKeyEnvVar)
	require.Equal(t, "key", req.APIKeyParam)
	require.Equal(t, "application/json", req.Headers["accept"])
}

func TestParse(t *testing.T) {
	w, err := Parse(webhook.Response{Body: sampleForecastJSON})
	require.NoError(t, err)
	require.Equal(t, "Seattle", w.City)
	require.Len(t, w.Forecast, 2)

	require.Equal(t, ForecastDay{
		Date:         "2026-07-23",
		MaxTempC:     27,
		MinTempC:     15.9,
		ChanceOfRain: 17,
		Condition:    "Sunny",
	}, w.Forecast[0])
	require.Equal(t, "Partly cloudy", w.Forecast[1].Condition)
	require.Equal(t, 4, w.Forecast[1].ChanceOfRain)
}

func TestParse_InvalidJSON(t *testing.T) {
	_, err := Parse(webhook.Response{Body: "not json"})
	require.Error(t, err)
}
