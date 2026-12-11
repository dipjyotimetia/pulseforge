// Package pubsub is the built-in publish and pull adapter.
//
// It implements port.Builtin over a Backend: an in-memory Broker where each
// group has its own cursor, or Google Cloud Pub/Sub (and its emulator)
// through GCPBackend when PULSEFORGE_PUBSUB_PROJECT is set.
package pubsub
