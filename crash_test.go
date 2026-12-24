package spindle_test

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"

	"pgregory.net/rapid"

	"github.com/jayyyyqwq/spindle"
	"github.com/jayyyyqwq/spindle/internal/memfs"
)

type tester interface {
	Helper()
	Fatalf(format string, args ...any)
}

// acked is every record whose Append returned success, by offset. Those are the
// ones the log promised to keep.
type acked struct {
	mu   sync.Mutex
	recs map[uint64]spindle.Record
}

func newAcked() *acked { return &acked{recs: map[uint64]spindle.Record{}} }

func (a *acked) add(first uint64, recs []spindle.Record) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for i, r := range recs {
		a.recs[first+uint64(i)] = r
	}
}

func (a *acked) max() (uint64, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var top uint64
	for off := range a.recs {
		if off+1 > top {
			top = off + 1
		}
	}
	return top, len(a.recs) > 0
}

// recoverAndCheck opens the log on a post-crash disk and checks what recovery
// must guarantee: it opens, offsets are consecutive, every acknowledged record
// still present is byte-for-byte what was written, nothing acknowledged was
// lost, the on-disk structure verifies, and the log accepts new writes.
func recoverAndCheck(t tester, disk *memfs.FS, a *acked, retention bool, mutate ...func(*spindle.Options)) *spindle.Log {
	t.Helper()
	opts := spindle.Options{Dir: dir, FS: disk, SegmentBytes: 300}
	for _, m := range mutate {
		m(&opts)
	}
	l, err := spindle.Open(opts)
	if err != nil {
		t.Fatalf("recovery failed to open the log: %v", err)
	}

	start, end := l.Start(), l.End()
	if !retention && start != 0 {
		t.Fatalf("start moved to %d without retention", start)
	}
	got, err := l.Read(start, 1<<30, 1<<30)
	if err != nil {
		t.Fatalf("reading the recovered log: %v", err)
	}
	if uint64(len(got)) != end-start {
		t.Fatalf("log claims offsets %d to %d but %d records can be read", start, end, len(got))
	}
	byOffset := map[uint64]spindle.Entry{}
	for i, e := range got {
		if e.Offset != start+uint64(i) {
			t.Fatalf("record %d has offset %d, want %d (a gap or a repeat)", i, e.Offset, start+uint64(i))
		}
		byOffset[e.Offset] = e
	}

	a.mu.Lock()
	for off, want := range a.recs {
		if off < start {
			if !retention {
				a.mu.Unlock()
				t.Fatalf("acknowledged record %d is below the log start %d", off, start)
			}
			continue // legitimately deleted by retention
		}
		e, ok := byOffset[off]
		if !ok {
			a.mu.Unlock()
			t.Fatalf("ACKNOWLEDGED record %d was lost (log ends at %d)", off, end)
		}
		if !bytes.Equal(e.Key, want.Key) || !bytes.Equal(e.Value, want.Value) {
			a.mu.Unlock()
			t.Fatalf("ACKNOWLEDGED record %d changed: got %q=%q, want %q=%q", off, e.Key, e.Value, want.Key, want.Value)
		}
	}
	a.mu.Unlock()

	rep, err := spindle.Verify(disk, dir)
	if err != nil || !rep.OK() || rep.TornTailBytes != 0 {
		t.Fatalf("verify after recovery: %+v %v", rep, err)
	}

	// The recovered log must keep working, at the right offset.
	off, err := l.Append(ctx, spindle.Record{Value: []byte("after recovery")})
	if err != nil || off != end {
		t.Fatalf("append after recovery: offset %d (want %d), %v", off, end, err)
	}
	return l
}

func payload(i, j int) spindle.Record {
	return spindle.Record{
		Key:   []byte(fmt.Sprintf("key-%d", i)),
		Value: bytes.Repeat([]byte{byte('a' + (i+j)%26)}, 10+(i*7+j*13)%50),
	}
}

// workload appends batches of 1 to 3 records and notes which were acknowledged.
func workload(l *spindle.Log, a *acked, batches int) {
	for i := 0; i < batches; i++ {
		recs := make([]spindle.Record, 1+i%3)
		for j := range recs {
			recs[j] = payload(i, j)
		}
		first, err := l.Append(ctx, recs...)
		if err != nil {
			return
		}
		a.add(first, recs)
	}
}

// TestCrashAtEveryStep runs a fixed workload once to count its disk operations
// (writes, fsyncs, file creations, directory syncs, deletions), then runs it
// again once per operation, killing the process just before that operation and
// cutting the power with the disk in a random state. After every one of those
// crashes, every acknowledged record must still be there.
func TestCrashAtEveryStep(t *testing.T) {
	for _, retention := range []bool{false, true} {
		t.Run(fmt.Sprintf("retention=%v", retention), func(t *testing.T) {
			mutate := func(o *spindle.Options) {
				if retention {
					o.RetentionBytes = 700
				}
			}
			run := func(fsys *memfs.FS) *acked {
				a := newAcked()
				opts := spindle.Options{Dir: dir, FS: fsys, SegmentBytes: 300}
				mutate(&opts)
				l, err := spindle.Open(opts)
				if err != nil {
					return a
				}
				workload(l, a, 40)
				_ = l.Close()
				return a
			}

			dry := memfs.New()
			run(dry)
			total := dry.Ops()
			t.Logf("the workload makes %d disk operations; crashing before each of them, 3 disk states each", total)

			for n := 1; n <= total; n++ {
				for seed := uint64(0); seed < 3; seed++ {
					fsys := memfs.New()
					fsys.FailAfter(n)
					a := run(fsys)

					disk := fsys.Crash(rand.New(rand.NewPCG(uint64(n), seed)))
					l := recoverAndCheck(t, disk, a, retention, mutate)
					l.Close()
				}
			}
		})
	}
}

// The same promise with several writers at once, where the interleaving (and so
// the batching) differs from run to run.
func TestCrashWithConcurrentWriters(t *testing.T) {
	for n := 1; n <= 160; n += 3 {
		fsys := memfs.New()
		fsys.FailAfter(n)
		a := newAcked()
		l, err := spindle.Open(spindle.Options{Dir: dir, FS: fsys, SegmentBytes: 300})
		if err == nil {
			var wg sync.WaitGroup
			for w := 0; w < 4; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; i < 15; i++ {
						recs := []spindle.Record{payload(w, i), payload(w+10, i)}
						first, err := l.Append(ctx, recs...)
						if err != nil {
							return
						}
						a.add(first, recs)
					}
				}()
			}
			wg.Wait()
			_ = l.Close()
		}

		disk := fsys.Crash(rand.New(rand.NewPCG(uint64(n), 99)))
		recoverAndCheck(t, disk, a, false).Close()
	}
}

// After a failed fsync the log must stop acknowledging anything, and what it
// already acknowledged must survive a crash.
func TestFailedFsyncStopsTheLog(t *testing.T) {
	fsys := memfs.New()
	l := open(t, fsys, small)
	a := newAcked()
	workload(l, a, 6)
	endBefore := l.End()

	fsys.FailSyncs(errors.New("disk on fire"))
	if _, err := l.Append(ctx, rec(100)); !errors.Is(err, spindle.ErrFailed) {
		t.Fatalf("append during a failing fsync: %v", err)
	}
	if l.End() != endBefore {
		t.Fatalf("a batch that failed to sync became visible: end %d -> %d", endBefore, l.End())
	}

	// Even if the disk recovers, the log must not carry on: it cannot know
	// what the failed fsync left behind.
	fsys.FailSyncs(nil)
	if _, err := l.Append(ctx, rec(101)); !errors.Is(err, spindle.ErrFailed) {
		t.Fatalf("append after a failed fsync must keep failing: %v", err)
	}
	_ = l.Close()

	disk := fsys.Crash(rand.New(rand.NewPCG(5, 5)))
	recoverAndCheck(t, disk, a, false).Close()
}

// TestRandomHistoryWithCrashes mixes appends, clean restarts, faults at random
// points and crashes, and checks the promise after each recovery.
func TestRandomHistoryWithCrashes(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		a := newAcked()
		disk := memfs.New()
		retention := rapid.Bool().Draw(rt, "retention")
		mutate := func(o *spindle.Options) {
			if retention {
				o.RetentionBytes = 900
			}
		}
		var l *spindle.Log
		reopen := func(d *memfs.FS) {
			disk = d
			l = recoverAndCheck(rt, disk, a, retention, mutate)
			// The record recoverAndCheck appended to prove the log works is not
			// part of the model: it is acknowledged, so it must survive too.
			if top, _ := a.max(); top < l.End() {
				first := l.End() - 1
				a.add(first, []spindle.Record{{Value: []byte("after recovery")}})
			}
		}
		l = nil
		reopen(disk)

		rt.Repeat(map[string]func(*rapid.T){
			"append": func(rt *rapid.T) {
				n := rapid.IntRange(1, 4).Draw(rt, "records")
				recs := make([]spindle.Record, n)
				for i := range recs {
					recs[i] = spindle.Record{
						Key:   rapid.SliceOfN(rapid.Byte(), 0, 8).Draw(rt, "key"),
						Value: rapid.SliceOfN(rapid.Byte(), 0, 120).Draw(rt, "value"),
					}
				}
				first, err := l.Append(ctx, recs...)
				if err != nil {
					rt.Fatalf("append on a healthy disk: %v", err)
				}
				a.add(first, recs)
			},
			"append then power cut": func(rt *rapid.T) {
				disk.FailAfter(rapid.IntRange(1, 8).Draw(rt, "ops until failure"))
				recs := []spindle.Record{{Value: rapid.SliceOfN(rapid.Byte(), 1, 150).Draw(rt, "value")}}
				first, err := l.Append(ctx, recs...)
				if err == nil {
					a.add(first, recs)
				}
				_ = l.Close()
				seed := rapid.Uint64().Draw(rt, "disk state")
				reopen(disk.Crash(rand.New(rand.NewPCG(seed, 1))))
			},
			"clean restart": func(rt *rapid.T) {
				if err := l.Close(); err != nil {
					rt.Fatalf("close: %v", err)
				}
				seed := rapid.Uint64().Draw(rt, "disk state")
				reopen(disk.Crash(rand.New(rand.NewPCG(seed, 2))))
			},
		})
		_ = l.Close()
	})
}
