//go:build unix

package main

import (
	"syscall"
	"time"
)

// cpuTime ist die bisher verbrauchte Rechenzeit des Programms.
func cpuTime() time.Duration {
	var u syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &u); err != nil {
		return 0
	}
	return time.Duration(u.Utime.Nano() + u.Stime.Nano())
}
