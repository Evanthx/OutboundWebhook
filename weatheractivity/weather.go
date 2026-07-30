// Package weather is a thin wrapper over the webhook library that fetches a
// forecast from weatherapi.com. It builds the webhook Request and parses the
// response into a compact Weather value; all HTTP/rate-limit logic lives in the
// shared webhook library.
package weatheractivity

import (
	"encoding/json"
	"strconv"

	"github.com/temporalio/outbound-webhook/webhook"
)

// weatherAPIKeyEnvVar names the environment variable holding the weatherapi.com
// API key. The webhook library resolves it on the worker; it is never in code.
const weatherAPIKeyEnvVar = "WEATHER_API_KEY"

// Input selects the forecast to fetch.
type Input struct {
	City string
	Days int
}

// ForecastDay is one day of the forecast (a subset of weatherapi's fields).
type ForecastDay struct {
	Date         string
	MaxTempC     float64
	MinTempC     float64
	ChanceOfRain int
	Condition    string
}

// Weather is the parsed forecast result.
type Weather struct {
	City     string
	Forecast []ForecastDay
}

// BuildRequest builds the webhook Request for a weatherapi.com forecast. The API
// key is passed by env-var NAME (resolved on the worker as the `key` query param),
// so the secret never enters the request payload or workflow history.
func BuildRequest(city string, days int) webhook.Request {
	return webhook.Request{
		URL:    "https://api.weatherapi.com/v1/forecast.json",
		Method: "GET",
		QueryParams: map[string]string{
			"q":    city,
			"days": strconv.Itoa(days),
		},
		APIKeyEnvVar: weatherAPIKeyEnvVar,
		APIKeyParam:  "key",
		Headers:      map[string]string{"accept": "application/json"},
	}
}

// apiResponse captures just the fields of the weatherapi.com forecast response
// that Weather needs.
type apiResponse struct {
	Location struct {
		Name string `json:"name"`
	} `json:"location"`
	Forecast struct {
		ForecastDay []struct {
			Date string `json:"date"`
			Day  struct {
				MaxTempC          float64 `json:"maxtemp_c"`
				MinTempC          float64 `json:"mintemp_c"`
				DailyChanceOfRain int     `json:"daily_chance_of_rain"`
				Condition         struct {
					Text string `json:"text"`
				} `json:"condition"`
			} `json:"day"`
		} `json:"forecastday"`
	} `json:"forecast"`
}

// Parse converts a webhook Response body (weatherapi.com forecast JSON) into a
// Weather value. It is a pure function, safe to call from workflow code.
func Parse(resp webhook.Response) (Weather, error) {
	var ar apiResponse
	if err := json.Unmarshal([]byte(resp.Body), &ar); err != nil {
		return Weather{}, err
	}
	w := Weather{City: ar.Location.Name}
	for _, d := range ar.Forecast.ForecastDay {
		w.Forecast = append(w.Forecast, ForecastDay{
			Date:         d.Date,
			MaxTempC:     d.Day.MaxTempC,
			MinTempC:     d.Day.MinTempC,
			ChanceOfRain: d.Day.DailyChanceOfRain,
			Condition:    d.Day.Condition.Text,
		})
	}
	return w, nil
}
