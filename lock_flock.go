//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd

package aol

import (
	"errors"
	"os"
	"syscall"
)

// lockFileExclusive takes an exclusive, non-blocking flock on f. flock locks
// are tied to the open file description: a second Open of the same LOCK
// file (even from the same process, via a different descriptor) conflicts
// with a lock held through another descriptor, and the kernel releases the
// lock automatically when every descriptor referencing it is closed or the
// owning process dies.
func lockFileExclusive(f *os.File) error {
	err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if err == nil {
		return nil
	}
	if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
		return errLockContended
	}
	return err
}

func unlockFile(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
}
