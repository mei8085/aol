//go:build !linux && !darwin && !dragonfly && !freebsd && !netbsd && !openbsd && !windows

package aol

import "os"

// lockFileExclusive is a no-op on platforms that do not provide an advisory
// file-lock primitive in the standard library. Write ownership is enforced on
// all supported deployment targets (Linux, macOS, the BSDs and Windows) via
// lock_flock.go / lock_windows.go.
func lockFileExclusive(_ *os.File) error { return nil }

func unlockFile(_ *os.File) error { return nil }
