// Package kafka is the Kafka sidecar adapter for contract v0.
//
// Produce is a Send operation on Execute. Consume is a Subscribe stream of
// records. The default broker is in-memory; Prepare with broker=franz dials
// a cluster through franz-go. Secrets accepted at Prepare stay in memory and
// are omitted from descriptors, outcomes, and event payloads.
package kafka
