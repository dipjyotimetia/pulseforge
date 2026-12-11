//go:build !unix

package record

func processCPUNanos() uint64 { return 0 }
