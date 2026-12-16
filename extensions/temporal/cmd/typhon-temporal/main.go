// Command typhon-temporal is the Temporal adapter (start_workflow, signal,
// query) as a typhon sidecar. It talks to a cluster through the frontend's
// HTTP API, so it needs no Temporal SDK.
//
//	go build -o bin/typhon-temporal ./extensions/temporal/cmd/typhon-temporal
//	typhon adapters add --lock <plan dir>/adapters.lock temporal bin/typhon-temporal
package main

import (
	"github.com/dipjyotimetia/typhon/extensions/sidecar"
	"github.com/dipjyotimetia/typhon/extensions/temporal"
)

func main() { sidecar.Main("typhon-temporal", temporal.NewHandler()) }
