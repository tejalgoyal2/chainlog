package wal

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

// syncFile flushes f to stable storage.
//
// On macOS plain fsync(2) only hands the data to the drive, which may keep it
// in a volatile write cache; a power cut can then lose writes that fsync
// reported as done. F_FULLFSYNC asks the drive to flush its cache too, which is
// the guarantee a write-ahead log needs. It is slower, and some file systems
// (network mounts, for one) do not support it, so fall back to fsync there.
func syncFile(f *os.File) error {
	var err error
	cerr := rawControl(f, func(fd uintptr) {
		_, err = unix.FcntlInt(fd, unix.F_FULLFSYNC, 0)
	})
	if cerr != nil {
		return cerr
	}
	if errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.ENOTTY) || errors.Is(err, unix.EINVAL) {
		return f.Sync()
	}
	return err
}

// rawControl runs fn with the file's descriptor without switching the file to
// blocking mode, which calling f.Fd() would do.
func rawControl(f *os.File, fn func(fd uintptr)) error {
	rc, err := f.SyscallConn()
	if err != nil {
		return err
	}
	return rc.Control(fn)
}
