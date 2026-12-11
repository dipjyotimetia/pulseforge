// Package controller is the in-memory run manager for one distributed run.
// It speaks the WorkerControl gRPC service, fences worker leases, and checks
// caller identity before mutating the run. Standalone engine/run is unchanged.
package controller
