//go:build windows

package spindle

import (
	"errors"
	"syscall"
	"time"
)

// errorSharingViolation is Windows error 32: the file is open elsewhere in a way
// that forbids this open. The syscall package does not export it.
const errorSharingViolation syscall.Errno = 32

// lockFile opens path with a share mode of zero, which makes Windows refuse every
// other open of the file for as long as this handle exists. The handle is closed
// when the process ends, so a crashed server leaves no stale lock.
//
// A sharing violation is retried for a moment before it is reported as ErrLocked.
// Another log holding the directory keeps the lock for as long as it lives, but a
// virus scanner that has the file open for a few milliseconds, or the teardown of
// a process that was just killed, looks the same for an instant, and a server that
// refuses to restart over that would be worse than the bug the lock prevents.
func lockFile(path string) (func() error, error) {
	name, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(lockRetryWindow)
	for {
		h, err := syscall.CreateFile(name, syscall.GENERIC_READ|syscall.GENERIC_WRITE, 0, nil,
			syscall.OPEN_ALWAYS, syscall.FILE_ATTRIBUTE_NORMAL, 0)
		if err == nil {
			return func() error { return syscall.CloseHandle(h) }, nil
		}
		var errno syscall.Errno
		if !errors.As(err, &errno) || errno != errorSharingViolation {
			return nil, err
		}
		if time.Now().After(deadline) {
			return nil, ErrLocked
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// lockRetryWindow is how long a sharing violation is retried before it counts as
// "another log has this directory".
const lockRetryWindow = 1500 * time.Millisecond
