package genericactivity

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"

	"go.temporal.io/sdk/temporal"

	"github.com/temporalio/outbound-webhook/genericactivity/generated"
	"github.com/temporalio/outbound-webhook/webhook"
)

// Activities is the generic API dispatcher, backed by the shared webhook library.
type Activities struct {
	wc *webhook.Client
	// baseURL overrides the API server for all calls (tests point a generated client
	// at an httptest server); empty means use each API's spec server.
	baseURL string
}

// New builds the generic activities against a shared webhook library instance.
func New(wc *webhook.Client) *Activities { return &Activities{wc: wc} }

// GenericRequest names an operation to invoke on a generated client:
//   - API is the generated package name (e.g. "apisguru").
//   - Operation is the generated method's base name (e.g. "GetMetrics"; the
//     dispatcher invokes "<Operation>WithResponse").
//   - Params, if set, is a JSON object unmarshaled into the operation's *Params
//     struct (query parameters).
//   - Server optionally overrides the API's default base URL.
type GenericRequest struct {
	API          string          `json:"api"`
	Operation    string          `json:"operation"`
	Params       json.RawMessage `json:"params,omitempty"`
	Server       string          `json:"server,omitempty"`
	APIKeyEnvVar string          `json:"apiKeyEnvVar,omitempty"`
	APIKeyParam  string          `json:"apiKeyParam,omitempty"`
}

// GenericResponse is the raw result: the HTTP status and the JSON body exactly as
// returned by the API. Parsing into a typed struct is left to the caller.
type GenericResponse struct {
	Status int
	Body   string
}

// CallAPI invokes any operation of any generated client by reflection, routing the
// HTTP call through the webhook library (via WebhookDoer). It is the single activity
// used for every generated API — there is no per-API Go code. This POC supports
// no-parameter and query-parameter operations; path parameters and request bodies
// return a UserError.
func (a *Activities) CallAPI(ctx context.Context, req GenericRequest, waiterID string) (GenericResponse, error) {
	factory, ok := generated.Factories[req.API]
	if !ok {
		return GenericResponse{}, userErrorf("unknown API %q", req.API)
	}
	server := a.baseURL
	if server == "" {
		server = req.Server
	}
	if server == "" {
		server = generated.DefaultServers[req.API]
	}

	client, err := factory(server, &WebhookDoer{
		wc:           a.wc,
		waiterID:     waiterID,
		apiKeyEnvVar: req.APIKeyEnvVar,
		apiKeyParam:  req.APIKeyParam,
	})
	if err != nil {
		return GenericResponse{}, temporal.NewApplicationErrorWithOptions(
			fmt.Sprintf("failed to build %q client: %v", req.API, err), webhook.ErrorNonRetriable,
			temporal.ApplicationErrorOptions{NonRetryable: true})
	}

	method := reflect.ValueOf(client).MethodByName(req.Operation + "WithResponse")
	if !method.IsValid() {
		return GenericResponse{}, userErrorf("unknown operation %q for API %q", req.Operation, req.API)
	}
	mt := method.Type()

	nFixed := mt.NumIn()
	if mt.IsVariadic() {
		nFixed-- // drop the trailing variadic reqEditors ...RequestEditorFn
	}
	args := make([]reflect.Value, 0, nFixed)
	for i := 0; i < nFixed; i++ {
		switch {
		case i == 0: // context.Context
			args = append(args, reflect.ValueOf(ctx))
		case mt.In(i).Kind() == reflect.Pointer && mt.In(i).Elem().Kind() == reflect.Struct:
			// A *Params struct carrying query parameters.
			pv := reflect.New(mt.In(i).Elem())
			if len(req.Params) > 0 {
				if err := json.Unmarshal(req.Params, pv.Interface()); err != nil {
					return GenericResponse{}, userErrorf("invalid params for %s.%s: %v", req.API, req.Operation, err)
				}
			}
			args = append(args, pv)
		default:
			return GenericResponse{}, userErrorf(
				"operation %s.%s takes an unsupported parameter (%s); this POC supports no-param and query-param operations only",
				req.API, req.Operation, mt.In(i))
		}
	}

	out := method.Call(args)
	if errv := out[len(out)-1]; !errv.IsNil() {
		return GenericResponse{}, errv.Interface().(error) // classified webhook error propagates
	}

	respVal := out[0].Elem() // *<Op>Response -> <Op>Response
	resp := GenericResponse{}
	if body := respVal.FieldByName("Body"); body.IsValid() && body.Kind() == reflect.Slice {
		resp.Body = string(body.Bytes())
	}
	if hr := respVal.FieldByName("HTTPResponse"); hr.IsValid() && !hr.IsNil() {
		resp.Status = int(hr.Elem().FieldByName("StatusCode").Int())
	}
	return resp, nil
}

func userErrorf(format string, args ...any) error {
	return temporal.NewApplicationErrorWithOptions(
		fmt.Sprintf(format, args...), webhook.ErrorUserError,
		temporal.ApplicationErrorOptions{NonRetryable: true})
}
