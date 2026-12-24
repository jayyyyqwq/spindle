//go:build !(linux || darwin || freebsd || netbsd || openbsd || dragonfly || windows)

package spindle

// lockFile does nothing on platforms without a lock this package knows how to
// take. Running two logs on one directory is then undetected and unsafe.
func lockFile(string) (func() error, error) { return func() error { return nil }, nil }
