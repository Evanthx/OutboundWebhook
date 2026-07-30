//go:build tools

// Package tools pins build-time tools (not compiled into any binary) so their
// versions and go.sum entries are tracked. Run `go generate ./genericactivity/...`
// (or genericactivity/generate.sh) to regenerate the OpenAPI clients.
package tools

import (
	_ "github.com/oapi-codegen/oapi-codegen/v2/cmd/oapi-codegen"
)
