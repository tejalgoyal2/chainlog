//go:build !darwin

package wal

import "os"

// syncFile flushes f to stable storage. On Linux fsync(2) already waits for
// the device to report the data written, so plain fsync is enough.
func syncFile(f *os.File) error { return f.Sync() }
