package aol

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// ErrLocked is returned by Open when the log directory already has a live
// writer. A directory is owned by at most one Log at a time, across both
// goroutines in one process and separate processes on the same host.
//
// The ownership is an advisory kernel lock on the LOCK file inside the log
// directory. It is released automatically when the owning Log is closed or
// the owning process exits (including an abnormal exit), so a crashed
// writer never leaves a lock that blocks later opens.
var ErrLocked = errors.New("aol: log directory is already owned by another writer")

// lockFileName is the fixed name of the directory ownership file. The file
// is kept for the lifetime of the log directory and is never deleted: a
// stable inode is required for flock coordination, and an empty LOCK file
// itself does not obstruct anything.
const lockFileName = "LOCK"

// errLockContended is mapped from the platform "lock held by someone else"
// condition to ErrLocked by acquireDirLock.
var errLockContended = errors.New("aol: lock contended")

// dirLock is an exclusive, non-blocking ownership lock for a log directory.
type dirLock struct {
	path string
	f    *os.File
}

// acquireDirLock creates (if needed) <dir>/LOCK and takes an exclusive
// non-blocking lock on it. If another writer currently owns the directory,
// the returned error wraps ErrLocked. On any failure the lock file handle is
// closed and no segment files are touched.
func acquireDirLock(dir string, perm os.FileMode) (*dirLock, error) {
	lockPath := filepath.Join(dir, lockFileName)
	f, err := os.OpenFile(lockPath, os.O_RDWR|os.O_CREATE, perm)
	if err != nil {
		return nil, fmt.Errorf("aol: open ownership file %s: %w", lockPath, err)
	}

	if err := lockFileExclusive(f); err != nil {
		_ = f.Close()
		if errors.Is(err, errLockContended) {
			return nil, fmt.Errorf("%w: %s", ErrLocked, lockPath)
		}
		return nil, fmt.Errorf("aol: acquire ownership lock %s: %w", lockPath, err)
	}

	return &dirLock{path: lockPath, f: f}, nil
}

// release drops the ownership lock and closes the lock file. It is safe to
// call on a zero/nil lock and is idempotent.
func (l *dirLock) release() error {
	if l == nil || l.f == nil {
		return nil
	}
	unlockErr := unlockFile(l.f)
	closeErr := l.f.Close()
	l.f = nil
	if unlockErr != nil {
		return unlockErr
	}
	return closeErr
}
