// Package sysres reads and adjusts the process resources a load generator
// runs out of first: open files (RLIMIT_NOFILE), memory (the cgroup limit,
// GOMEMLIMIT) and ephemeral ports. Everything here is best effort: where a
// platform has no such limit, or it cannot be read, the functions report
// that and change nothing.
package sysres
