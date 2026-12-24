package spindle_test

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"sort"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jayyyyqwq/spindle"
	"github.com/jayyyyqwq/spindle/internal/memfs"
)

// Two logs on one directory would each assign offset 0 and overwrite the other's
// bytes. The second Open must be refused, and a crashed process's lock must not
// outlive it.
func TestSecondLogOnTheSameDirectoryIsRefused(t *testing.T) {
	fsys := memfs.New()
	first := open(t, fsys)
	appendN(t, first, 0, 3)

	if _, err := spindle.Open(spindle.Options{Dir: dir, FS: fsys}); !errors.Is(err, spindle.ErrLocked) {
		t.Fatalf("a second Open on a locked directory: want ErrLocked, got %v", err)
	}
	checkRecords(t, readAll(t, first), 0, 3) // the refused Open changed nothing

	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second := open(t, fsys) // fine once the first is closed
	checkRecords(t, readAll(t, second), 0, 3)
	second.Close()
}

func TestAFailedOpenReleasesItsLock(t *testing.T) {
	fsys := memfs.New()
	l := open(t, fsys)
	appendN(t, l, 0, 2)
	l.Close()

	// A segment whose first frame has the wrong offset makes Open fail after it
	// took the lock. The lock must not stay held.
	fsys.WriteFile(dir+"/00000000000000000500.log", []byte{})
	data, _ := fsys.ReadFile(dir + "/00000000000000000000.log")
	fsys.WriteFile(dir+"/00000000000000000500.log", data)
	if _, err := spindle.Open(spindle.Options{Dir: dir, FS: fsys}); !errors.Is(err, spindle.ErrCorrupt) {
		t.Fatalf("want ErrCorrupt, got %v", err)
	}
	if _, err := spindle.Open(spindle.Options{Dir: dir, FS: fsys}); errors.Is(err, spindle.ErrLocked) {
		t.Fatal("the failed Open left the directory locked")
	}
}

func TestTheRealFilesystemLocksToo(t *testing.T) {
	opts := spindle.Options{Dir: t.TempDir()}
	first, err := spindle.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := spindle.Open(opts); !errors.Is(err, spindle.ErrLocked) {
		t.Fatalf("want ErrLocked, got %v", err)
	}
	first.Close()
	again, err := spindle.Open(opts)
	if err != nil {
		t.Fatalf("the directory should be free after Close: %v", err)
	}
	again.Close()
}

func TestReadAfterCloseSaysClosed(t *testing.T) {
	l := open(t, memfs.New())
	appendN(t, l, 0, 5)
	l.Close()
	if _, err := l.Read(0, 10, 1<<20); !errors.Is(err, spindle.ErrClosed) {
		t.Fatalf("a read on a closed log must say so (not 'deleted by retention'): %v", err)
	}
}

// If a segment cannot be deleted, retention must not carry on deleting newer ones.
// That would leave a gap on disk which reappears at the next Open as a corrupt log.
func TestRetentionNeverDeletesPastASegmentItCouldNotDelete(t *testing.T) {
	fsys := memfs.New()
	opts := func(o *spindle.Options) { o.SegmentBytes = 300; o.RetentionBytes = 800 }
	l := open(t, fsys, opts)

	fsys.BlockRemove("00000000000000000000.log") // the oldest segment is held by "another program"
	appendN(t, l, 0, 120)
	l.Close()

	names, _ := fsys.List(dir)
	var segs []string
	for _, n := range names {
		if len(n) > 4 && n[len(n)-4:] == ".log" {
			segs = append(segs, n)
		}
	}
	sort.Strings(segs)
	if segs[0] != "00000000000000000000.log" {
		t.Fatalf("the blocked segment should still be on disk: %v", segs)
	}
	// Segments must be a contiguous run: no gap behind the stuck one.
	rep, err := spindle.Verify(fsys, dir)
	if err != nil || !rep.OK() {
		t.Fatalf("verify after a blocked delete: %+v %v", rep, err)
	}

	// Once the file is free the backlog is cleared.
	fsys.BlockRemove("")
	l = open(t, fsys, opts)
	defer l.Close()
	appendN(t, l, 120, 120)
	if l.Start() == 0 {
		t.Fatal("retention never recovered after the file was released")
	}
	rep, err = spindle.Verify(fsys, dir)
	if err != nil || !rep.OK() {
		t.Fatalf("verify: %+v %v", rep, err)
	}
	if _, err := l.Read(l.Start(), 1<<20, 1<<30); err != nil {
		t.Fatalf("the log is unreadable from its start: %v", err)
	}
}

type failRetentionSyncFS struct {
	*memfs.FS
	removals atomic.Int64
}

func (f *failRetentionSyncFS) Remove(name string) error {
	if err := f.FS.Remove(name); err != nil {
		return err
	}
	f.removals.Add(1)
	return nil
}

func (f *failRetentionSyncFS) SyncDir(dir string) error {
	if f.removals.Load() > 0 {
		return errors.New("simulated failure to sync segment removal")
	}
	return f.FS.SyncDir(dir)
}

func TestRetentionStopsWhenADirectorySyncFails(t *testing.T) {
	fsys := &failRetentionSyncFS{FS: memfs.New()}
	l := open(t, fsys, small, func(o *spindle.Options) { o.RetentionBytes = 800 })
	defer l.Close()

	var appendErr error
	var acknowledged uint64
	for i := 0; i < 100; i++ {
		if _, appendErr = l.Append(ctx, rec(i)); appendErr != nil {
			break
		}
		acknowledged++
	}
	if !errors.Is(appendErr, spindle.ErrFailed) || fsys.removals.Load() != 1 || l.End() != acknowledged {
		t.Fatalf("append=%v removals=%d acknowledged=%d end=%d", appendErr, fsys.removals.Load(), acknowledged, l.End())
	}
	if _, err := l.Append(ctx, rec(100)); !errors.Is(err, spindle.ErrFailed) {
		t.Fatalf("write after failed retention sync: %v", err)
	}
	disk := fsys.Crash(rand.New(rand.NewPCG(1, 2)))
	report, err := spindle.Verify(disk, dir)
	if err != nil || !report.OK() || report.NextOffset != acknowledged {
		t.Fatalf("recovered disk is inconsistent: %+v %v", report, err)
	}
}

// Appends racing a Close either succeed or get ErrClosed, never panic or hang.
func TestAppendsRacingCloseNeverPanic(t *testing.T) {
	for round := 0; round < 20; round++ {
		l := open(t, memfs.New())
		var wg sync.WaitGroup
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 50; i++ {
					if _, err := l.Append(ctx, rec(i)); err != nil && !errors.Is(err, spindle.ErrClosed) {
						t.Errorf("append: %v", err)
						return
					}
				}
			}()
		}
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		wg.Wait()
	}
}

func TestManyDirectoriesDoNotInterfere(t *testing.T) {
	fsys := memfs.New()
	var logs []*spindle.Log
	for i := 0; i < 5; i++ {
		l, err := spindle.Open(spindle.Options{Dir: fmt.Sprintf("data/t%d", i), FS: fsys})
		if err != nil {
			t.Fatal(err)
		}
		logs = append(logs, l)
	}
	for i, l := range logs {
		if _, err := l.Append(ctx, rec(i)); err != nil {
			t.Fatal(err)
		}
	}
	for _, l := range logs {
		if l.End() != 1 {
			t.Fatalf("a log on another directory was affected: end %d", l.End())
		}
		l.Close()
	}
}
