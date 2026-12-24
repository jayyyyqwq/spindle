// Package memfs is an in-memory filesystem that models what a real disk
// promises, and what it does not, so a log can be crashed at any step.
//
// A file has two states. The page cache is what reads see. The durable image is
// what a power cut would leave behind: only what was Synced. Bytes written
// since the last Sync may survive a crash, vanish, or survive in part, because
// a disk writes sectors in any order. Creating or removing a file is durable
// only after SyncDir.
//
// Crash builds the disk as it might look after power loss. FailAfter makes the
// n-th mutating call fail and every call after it, which stands in for the
// process dying between two system calls.
package memfs

import (
	"errors"
	"io"
	"io/fs"
	"math"
	"math/rand/v2"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/jayyyyqwq/spindle"
)

// ErrInjected is returned by every call once a fault has been injected.
var ErrInjected = errors.New("memfs: injected fault")

const sector = 512

type file struct {
	data      []byte // what reads see (page cache)
	durable   []byte // what survives a power cut
	dirtyFrom int    // lowest offset changed since the last Sync, or math.MaxInt

	// After a failed Sync the kernel drops the dirty pages and marks them clean,
	// so a later successful Sync does not write them. lostFrom and lostTo are the
	// byte range whose pages were dropped; the next successful Sync leaves that
	// range as it was on disk.
	lostFrom, lostTo int
}

// FS is a simulated filesystem. It is safe for concurrent use.
type FS struct {
	mu    sync.Mutex
	files map[string]*file
	dirs  map[string]bool

	// Directory changes not yet made durable by SyncDir.
	pendingCreate map[string]bool
	pendingRemove map[string]*file
	pendingDir    map[string]bool // directories created but not yet entered durably in their parent
	locks         map[string]bool
	blockRemove   string

	ops      int // mutating calls so far
	failAt   int // fail when ops reaches this; 0 means never
	dead     bool
	syncs    int
	syncErr  error
	dirSyncs int
}

var _ spindle.FS = (*FS)(nil)

// New returns an empty filesystem.
func New() *FS {
	return &FS{
		files:         map[string]*file{},
		dirs:          map[string]bool{},
		pendingCreate: map[string]bool{},
		pendingRemove: map[string]*file{},
		pendingDir:    map[string]bool{},
		locks:         map[string]bool{},
	}
}

// FailAfter makes the n-th mutating call from now fail with ErrInjected, along
// with every call after it. n = 1 fails the very next one.
func (f *FS) FailAfter(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failAt = f.ops + n
}

// Ops is the number of mutating calls made so far (writes, syncs, truncates,
// creations, removals, directory syncs).
func (f *FS) Ops() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.ops
}

// Dead reports whether an injected fault has fired.
func (f *FS) Dead() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.dead
}

// SyncCount is how many file Sync calls have succeeded.
func (f *FS) SyncCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.syncs
}

// FailSyncs makes every file Sync return err, as a failing disk would, without
// killing the process. Pass nil to stop.
func (f *FS) FailSyncs(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.syncErr = err
}

// step counts one mutating call and reports whether it must fail.
func (f *FS) step() error {
	if f.dead {
		return ErrInjected
	}
	f.ops++
	if f.failAt != 0 && f.ops >= f.failAt {
		f.dead = true
		return ErrInjected
	}
	return nil
}

func (f *FS) MkdirAll(dir string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.dead {
		return ErrInjected
	}
	var created []string
	for d := filepath.Clean(dir); d != "." && d != string(filepath.Separator) && !f.dirs[d]; d = filepath.Dir(d) {
		created = append(created, d)
	}
	if len(created) == 0 {
		return nil
	}
	if err := f.step(); err != nil {
		return err
	}
	for _, d := range created {
		f.dirs[d] = true
		f.pendingDir[d] = true
	}
	return nil
}

func (f *FS) Open(name string, create bool) (spindle.File, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	name = filepath.Clean(name)
	if f.dead {
		return nil, ErrInjected
	}
	fl, ok := f.files[name]
	if !ok {
		if !create {
			return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
		}
		if !f.dirs[filepath.Dir(name)] {
			return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
		}
		if err := f.step(); err != nil {
			return nil, err
		}
		fl = &file{dirtyFrom: math.MaxInt}
		f.files[name] = fl
		f.pendingCreate[name] = true
		delete(f.pendingRemove, name)
	}
	return &handle{fs: f, name: name, f: fl}, nil
}

// BlockRemove makes Remove fail for any file whose name contains substr, as if
// another program (a virus scanner, a backup tool) had it open. An empty substr
// lifts the block.
func (f *FS) BlockRemove(substr string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.blockRemove = substr
}

func (f *FS) Remove(name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	name = filepath.Clean(name)
	if f.dead {
		return ErrInjected
	}
	if f.blockRemove != "" && strings.Contains(name, f.blockRemove) {
		return &fs.PathError{Op: "remove", Path: name, Err: errors.New("the file is in use by another process")}
	}
	fl, ok := f.files[name]
	if !ok {
		return &fs.PathError{Op: "remove", Path: name, Err: fs.ErrNotExist}
	}
	if err := f.step(); err != nil {
		return err
	}
	delete(f.files, name)
	if f.pendingCreate[name] {
		delete(f.pendingCreate, name) // never became durable, nothing to undo
	} else {
		f.pendingRemove[name] = fl
	}
	return nil
}

func (f *FS) List(dir string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	dir = filepath.Clean(dir)
	if f.dead {
		return nil, ErrInjected
	}
	if !f.dirs[dir] {
		return nil, &fs.PathError{Op: "readdir", Path: dir, Err: fs.ErrNotExist}
	}
	var names []string
	for name := range f.files {
		if filepath.Dir(name) == dir {
			names = append(names, filepath.Base(name))
		}
	}
	for d := range f.dirs {
		if filepath.Dir(d) == dir {
			names = append(names, filepath.Base(d))
		}
	}
	sort.Strings(names)
	return names, nil
}

// ListDirs lists the subdirectories of dir.
func (f *FS) ListDirs(dir string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	dir = filepath.Clean(dir)
	if f.dead {
		return nil, ErrInjected
	}
	if !f.dirs[dir] {
		return nil, &fs.PathError{Op: "readdir", Path: dir, Err: fs.ErrNotExist}
	}
	var names []string
	for d := range f.dirs {
		if filepath.Dir(d) == dir {
			names = append(names, filepath.Base(d))
		}
	}
	sort.Strings(names)
	return names, nil
}

// Lock takes an exclusive lock on dir, as a real filesystem lock would: a second
// Lock fails with spindle.ErrLocked until the first is released. A crashed
// filesystem (see Crash) starts with no locks held, like a rebooted machine.
func (f *FS) Lock(dir string) (func() error, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	dir = filepath.Clean(dir)
	if f.dead {
		return nil, ErrInjected
	}
	if f.locks[dir] {
		return nil, spindle.ErrLocked
	}
	f.locks[dir] = true
	return func() error {
		f.mu.Lock()
		defer f.mu.Unlock()
		delete(f.locks, dir)
		return nil
	}, nil
}

func (f *FS) SyncDir(dir string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	dir = filepath.Clean(dir)
	if err := f.step(); err != nil {
		return err
	}
	f.dirSyncs++
	for name := range f.pendingCreate {
		if filepath.Dir(name) == dir {
			delete(f.pendingCreate, name)
		}
	}
	for name := range f.pendingRemove {
		if filepath.Dir(name) == dir {
			delete(f.pendingRemove, name)
		}
	}
	for d := range f.pendingDir {
		if filepath.Dir(d) == dir {
			delete(f.pendingDir, d)
		}
	}
	return nil
}

// handle is an open file.
type handle struct {
	fs     *FS
	name   string
	f      *file
	closed bool
}

func (h *handle) ReadAt(p []byte, off int64) (int, error) {
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	if h.fs.dead {
		return 0, ErrInjected
	}
	if h.closed {
		return 0, fs.ErrClosed
	}
	if off >= int64(len(h.f.data)) {
		return 0, io.EOF
	}
	n := copy(p, h.f.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (h *handle) WriteAt(p []byte, off int64) (int, error) {
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	if h.closed {
		return 0, fs.ErrClosed
	}
	if err := h.fs.step(); err != nil {
		return 0, err
	}
	if end := int(off) + len(p); end > len(h.f.data) {
		h.f.data = append(h.f.data, make([]byte, end-len(h.f.data))...)
	}
	copy(h.f.data[off:], p)
	h.f.dirtyFrom = min(h.f.dirtyFrom, int(off))
	return len(p), nil
}

func (h *handle) Sync() error {
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	if h.closed {
		return fs.ErrClosed
	}
	if err := h.fs.step(); err != nil {
		return err
	}
	if h.fs.syncErr != nil {
		// The dirty pages are dropped, not retried.
		if h.f.dirtyFrom != math.MaxInt {
			if h.f.lostTo == 0 || h.f.dirtyFrom < h.f.lostFrom {
				h.f.lostFrom = h.f.dirtyFrom
			}
			h.f.lostTo = max(h.f.lostTo, len(h.f.data))
			h.f.dirtyFrom = math.MaxInt
		}
		return h.fs.syncErr
	}
	next := append([]byte(nil), h.f.data...)
	for i := h.f.lostFrom; i < min(h.f.lostTo, len(next)); i++ {
		if i < len(h.f.durable) {
			next[i] = h.f.durable[i] // the lost pages never reached the disk
		} else {
			next[i] = 0
		}
	}
	h.f.durable = next
	h.f.lostFrom, h.f.lostTo = 0, 0
	h.f.dirtyFrom = math.MaxInt
	h.fs.syncs++
	return nil
}

func (h *handle) Truncate(size int64) error {
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	if h.closed {
		return fs.ErrClosed
	}
	if err := h.fs.step(); err != nil {
		return err
	}
	if int(size) < len(h.f.data) {
		h.f.data = h.f.data[:size]
	} else if int(size) > len(h.f.data) {
		h.f.data = append(h.f.data, make([]byte, int(size)-len(h.f.data))...)
	}
	h.f.dirtyFrom = min(h.f.dirtyFrom, int(size))
	return nil
}

func (h *handle) Size() (int64, error) {
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	if h.fs.dead {
		return 0, ErrInjected
	}
	return int64(len(h.f.data)), nil
}

func (h *handle) Close() error {
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	h.closed = true
	return nil
}

// Crash returns the disk as it might look after a power cut. The receiver is
// left alone but should be considered dead: use the result.
//
// For each file: if its creation or removal was never made durable by SyncDir,
// it may or may not exist. Its content is the durable image plus an arbitrary,
// sector-by-sector mix of the unsynced changes, possibly cut short and possibly
// with a torn final sector. Everything that was Synced is untouched.
func (f *FS) Crash(rng *rand.Rand) *FS {
	f.mu.Lock()
	defer f.mu.Unlock()

	out := New()

	// A directory whose entry in its parent was never made durable can vanish,
	// and everything inside it goes with it.
	var vanished []string
	for d := range f.pendingDir {
		if rng.IntN(2) == 0 {
			vanished = append(vanished, d)
		}
	}
	gone := func(p string) bool {
		for _, v := range vanished {
			if p == v || strings.HasPrefix(p, v+string(filepath.Separator)) {
				return true
			}
		}
		return false
	}

	for d := range f.dirs {
		if !gone(d) {
			out.dirs[d] = true
		}
	}
	keep := func(name string, fl *file) {
		img := fl.image(rng)
		out.files[name] = &file{data: img, durable: append([]byte(nil), img...), dirtyFrom: math.MaxInt}
	}
	for name, fl := range f.files {
		if gone(name) {
			continue
		}
		if f.pendingCreate[name] && rng.IntN(2) == 0 {
			continue // the directory entry was lost
		}
		keep(name, fl)
	}
	for name, fl := range f.pendingRemove {
		if !gone(name) && rng.IntN(2) == 0 {
			keep(name, fl) // the removal was lost
		}
	}
	return out
}

// image is the content of a file after a power cut.
func (fl *file) image(rng *rand.Rand) []byte {
	if fl.dirtyFrom == math.MaxInt {
		return append([]byte(nil), fl.durable...)
	}
	start := min(fl.dirtyFrom, len(fl.durable))
	end := max(len(fl.data), len(fl.durable))

	img := append([]byte(nil), fl.durable[:start]...)
	for s := start; s < end; s += sector {
		e := min(s+sector, end)
		chunk := make([]byte, e-s)
		fromData, fromDurable := span(fl.data, s, e), span(fl.durable, s, e)
		first, second := fromData, fromDurable
		if rng.IntN(2) == 0 {
			first, second = fromDurable, fromData
		}
		n := copy(chunk, first)
		if n < len(chunk) {
			copy(chunk[n:], second[min(n, len(second)):])
		}
		img = append(img, chunk...)
	}
	// The file size update may not have reached the disk either.
	img = img[:start+rng.IntN(len(img)-start+1)]
	// A final sector can be torn: part of it is garbage.
	if len(img) > start && rng.IntN(4) == 0 {
		tail := min(sector, len(img)-start)
		for i := len(img) - tail + rng.IntN(tail); i < len(img); i++ {
			img[i] = byte(rng.IntN(256))
		}
	}
	return img
}

func span(b []byte, from, to int) []byte {
	if from >= len(b) {
		return nil
	}
	return b[from:min(to, len(b))]
}

// ReadFile returns a copy of a file's current (page cache) content.
func (f *FS) ReadFile(name string) ([]byte, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fl, ok := f.files[filepath.Clean(name)]
	if !ok {
		return nil, false
	}
	return append([]byte(nil), fl.data...), true
}

// WriteFile replaces a file's content and makes it durable, for building
// fixtures (a corrupt segment, say) without going through the log.
func (f *FS) WriteFile(name string, data []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	name = filepath.Clean(name)
	for d := filepath.Dir(name); d != "." && d != string(filepath.Separator); d = filepath.Dir(d) {
		f.dirs[d] = true
	}
	f.files[name] = &file{
		data:      append([]byte(nil), data...),
		durable:   append([]byte(nil), data...),
		dirtyFrom: math.MaxInt,
	}
	delete(f.pendingCreate, name)
}
