//go:build !unix

package bench

import "time"

// cpuTime is zero where process CPU time is not read.
func cpuTime() time.Duration { return 0 }

// peakRSS is zero where it is not read.
func peakRSS() float64 { return 0 }
