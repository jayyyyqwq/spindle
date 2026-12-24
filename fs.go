package spindle

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

// File is the part of a file the log uses. Writes go to explicit offsets
// because the log tracks its own end position; it never relies on append mode,
// which behaves differently across platforms.
type File interface {
	ReadAt(p []byte, off int64) (int, error)
	WriteAt(p []byte, off int64) (int, error)
	// Sync makes everything written so far durable.
	Sync() error
	// Truncate cuts the file to size bytes. Like a write, it is durable only
	// after the next Sync.
	Truncate(size int64) error
	Size() (int64, error)
	Close() error
}

// FS is the part of a filesystem the log uses. It exists so tests can replace
// the disk with a simulation that crashes on demand (internal/memfs).
type FS interface {
	MkdirAll(dir string) error
	// Open opens a file for reading and writing, creating it if create is true.
	Open(name string, create bool) (File, error)
	Remove(name string) error
	// List returns the base names of the entries in dir.
	List(dir string) ([]string, error)
	// ListDirs returns the base names of the subdirectories of dir only.
	ListDirs(dir string) ([]string, error)
	// SyncDir makes creations and removals in dir durable. A new file's data
	// can be synced and still vanish in a crash unless its directory is synced.
	SyncDir(dir string) error
}

// Locker is implemented by file systems that can lock a directory against other
// users. The log takes the lock in Open and releases it in Close. Two logs on one
// directory would each assign offsets and overwrite the other's bytes, so Open
// fails with ErrLocked instead of letting that happen. The lock must go away if
// the process dies, so that a crashed server can be restarted.
type Locker interface {
	Lock(dir string) (unlock func() error, err error)
}

// OSFS returns an FS backed by the real filesystem.
func OSFS() FS { return osFS{} }

type osFS struct{}

// Lock locks dir with an operating-system lock on a file named LOCK inside it,
// which the system releases if the process ends.
func (osFS) Lock(dir string) (func() error, error) {
	return lockFile(filepath.Join(dir, "LOCK"))
}

func (osFS) ListDirs(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, e := range entries {
		if e.IsDir() {
			names = append(names, e.Name())
		}
	}
	return names, nil
}

func (osFS) MkdirAll(dir string) error { return os.MkdirAll(dir, 0o755) }

func (osFS) Open(name string, create bool) (File, error) {
	flag := os.O_RDWR
	if create {
		flag |= os.O_CREATE
	}
	f, err := os.OpenFile(name, flag, 0o644)
	if err != nil {
		return nil, err
	}
	return osFile{f}, nil
}

// OpenReadOnly lets verification inspect mounted snapshots without write access.
func (osFS) OpenReadOnly(name string) (File, error) {
	f, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	return osFile{f}, nil
}

func (osFS) Remove(name string) error { return os.Remove(name) }

func (osFS) List(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names, nil
}

// SyncDir fsyncs a directory. Windows does not allow opening a directory this
// way; NTFS journals metadata operations itself, so it is skipped there. That
// is a platform difference, not proof of equal durability (see the README).
func (osFS) SyncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	if err := d.Sync(); err != nil && !errors.Is(err, fs.ErrInvalid) {
		return err
	}
	return nil
}

type osFile struct{ *os.File }

func (f osFile) Size() (int64, error) {
	st, err := f.File.Stat()
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}

// makeDirDurable creates dir and fsyncs the parent of every directory on the
// way down to it. A directory is only a name in its parent until that parent is
// synced, so without this a crash could remove a whole new log, acknowledged
// records included, even though every file inside had been fsynced.
func makeDirDurable(fsys FS, dir string) error {
	if err := fsys.MkdirAll(dir); err != nil {
		return err
	}
	for d := filepath.Clean(dir); ; {
		parent := filepath.Dir(d)
		if err := fsys.SyncDir(parent); err != nil {
			return err
		}
		if parent == d || parent == "." || parent == string(filepath.Separator) {
			return nil
		}
		d = parent
	}
}

// join is filepath.Join for the log's own names.
func join(dir, name string) string { return filepath.Join(dir, name) }

// isMissing reports whether err means the file does not exist.
func isMissing(err error) bool { return errors.Is(err, fs.ErrNotExist) }

// hasSuffix is strings.HasSuffix, kept short at call sites.
func hasSuffix(s, suffix string) bool { return strings.HasSuffix(s, suffix) }
