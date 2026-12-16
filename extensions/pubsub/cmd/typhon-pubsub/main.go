// Command typhon-pubsub is the Google Cloud Pub/Sub adapter (publish,
// pull) as a typhon sidecar, over the Pub/Sub REST API or its emulator.
//
//	go build -o bin/typhon-pubsub ./extensions/pubsub/cmd/typhon-pubsub
//	typhon adapters add --lock <plan dir>/adapters.lock pubsub bin/typhon-pubsub
package main

import (
	"github.com/dipjyotimetia/typhon/extensions/pubsub"
	"github.com/dipjyotimetia/typhon/extensions/sidecar"
)

func main() { sidecar.Main("typhon-pubsub", pubsub.NewHandler()) }
