// Package pubsub is the publish and pull adapter, served as a sidecar by
// cmd/typhon-pubsub.
//
// It works over a Backend: an in-memory Broker where each group has its
// own cursor (lab runs), or Google Cloud Pub/Sub and its emulator through
// GCPBackend when the project option is set. It is not linked into the
// typhon binary.
package pubsub
