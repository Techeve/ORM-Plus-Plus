//go:build !linux

package orm

import "syscall"

// limitUnacknowledged gibt es nur unter Linux, wo Server laufen.
func limitUnacknowledged(string, string, syscall.RawConn) error { return nil }
