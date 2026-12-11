// Package mockserver is a multi-protocol system under test for demos,
// examples and accuracy checks: a small shop HTTP API, a WebSocket chat,
// gRPC unary and bidi echo services, and in-memory stand-ins for the Google
// Cloud Pub/Sub REST API and Temporal's HTTP API, all with configured,
// seeded service times and error rates.
//
// Every request's server-side service time is recorded exactly (HDR, three
// significant digits) and served at /mock/stats (JSON) and /metrics
// (Prometheus), so what a load test reports can be checked against what
// the server actually did. `pulseforge mock-server` runs it; the demo stack
// in deploy/demo runs it as a container.
package mockserver
