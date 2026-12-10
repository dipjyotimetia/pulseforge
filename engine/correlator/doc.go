// Package correlator matches adapter deliveries to waiting sessions by plan key.
//
// Keys are opaque strings computed by the interpreter. This package does not
// import the interpreter. Payloads queue FIFO per key, and Deliver may run
// before Register or Await. Shard assigns a stable partition for the M3 role.
package correlator
