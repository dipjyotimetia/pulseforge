// Package host sits between the interpreter and concrete adapters.
//
// Built-in adapters run in-process. Sidecars speak gRPC over a Unix socket.
// Both are exposed as port.AdapterPort. Secrets passed to Prepare are forwarded
// and never logged.
package host
