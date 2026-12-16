// Package temporal is the Temporal Call adapter (start_workflow, signal,
// query), served as a sidecar by cmd/typhon-temporal.
//
// It talks to a Client: MemClient in memory (lab runs), or HTTPClient
// against a real cluster's HTTP API (the http adapter option). It does not
// import the Temporal SDK, and it is not linked into the typhon binary.
package temporal
