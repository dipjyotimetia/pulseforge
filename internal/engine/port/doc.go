// Package port is the interpreter-facing adapter boundary.
//
// Scheduler, interpreter, and recorder code depend on this package and on
// plan/evidence contracts. They do not import net/http or gRPC. Built-in
// adapters implement Builtin. The adapter host adapts Builtin and sidecar
// gRPC clients to AdapterPort.
package port
