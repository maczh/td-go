package main

import (
	"fmt"
	"os"
	"runtime/pprof"
)

// startCPUProfile opens a CPU profile for the timed section, which is how the gap between the two
// native routes gets attributed: without it, a shortfall reads as "the encoder is slow" whether the time
// went to encoding, to allocations, or to waiting on the socket.
//
// An empty path means no profiling, and the returned teardown is then a no-op.
func startCPUProfile(path string) (func(), error) {
	if path == "" {
		return func() {}, nil
	}
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	if err := pprof.StartCPUProfile(f); err != nil {
		f.Close()
		return nil, err
	}
	return func() {
		// Stopped before the file closes, otherwise the profile lacks its symbols.
		pprof.StopCPUProfile()
		if err := f.Close(); err != nil {
			fmt.Fprintf(os.Stderr, "bench: close %s: %v\n", path, err)
		}
	}, nil
}
