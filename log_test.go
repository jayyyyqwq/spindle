package spindle_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jayyyyqwq/spindle"
	"github.com/jayyyyqwq/spindle/internal/memfs"
)

var ctx = context.Background()

const dir = "data/topic"

func open(t testing.TB, fsys spindle.FS, mutate ...func(*spindle.Options)) *spindle.Log {
	t.Helper()
	opts := spindle.Options{Dir: dir, FS: fsys, SegmentBytes: 1 << 20}
	for _, m := range mutate {
		m(&opts)
	}
	l, err := spindle.Open(opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return l
}

func small(o *spindle.Options) { o.SegmentBytes = 300 }

func rec(i int) spindle.Record {
	return spindle.Record{Key: []byte(fmt.Sprintf("k%d", i)), Value: []byte(fmt.Sprintf("value-%d", i))}
}

func appendN(t testing.TB, l *spindle.Log, from, n int) {
	t.Helper()
	for i := from; i < from+n; i++ {
		off, err := l.Append(ctx, rec(i))
		if err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
		if off != uint64(i) {
			t.Fatalf("append %d got offset %d", i, off)
		}
	}
}

func readAll(t testing.TB, l *spindle.Log) []spindle.Entry {
	t.Helper()
	got, err := l.Read(l.Start(), 1<<30, 1<<30)
	if err != nil {
		t.Fatalf("read all: %v", err)
	}
	return got
}

func checkRecords(t testing.TB, got []spindle.Entry, first, n int) {
	t.Helper()
	if len(got) != n {
		t.Fatalf("want %d records, got %d", n, len(got))
	}
	for i, e := range got {
		want := rec(first + i)
		if e.Offset != uint64(first+i) || !bytes.Equal(e.Key, want.Key) || !bytes.Equal(e.Value, want.Value) {
			t.Fatalf("record %d: %+v, want offset %d %q=%q", i, e, first+i, want.Key, want.Value)
		}
	}
}

func TestAppendAndReadBack(t *testing.T) {
	l := open(t, memfs.New())
	defer l.Close()

	first, err := l.Append(ctx, rec(0), rec(1), rec(2))
	if err != nil || first != 0 {
		t.Fatalf("first batch: %d %v", first, err)
	}
	first, err = l.Append(ctx, rec(3))
	if err != nil || first != 3 {
		t.Fatalf("second batch: %d %v", first, err)
	}
	if l.Start() != 0 || l.End() != 4 {
		t.Fatalf("start/end: %d/%d", l.Start(), l.End())
	}
	checkRecords(t, readAll(t, l), 0, 4)
}

func TestEmptyAppendIsANoOp(t *testing.T) {
	l := open(t, memfs.New())
	defer l.Close()
	if off, err := l.Append(ctx); err != nil || off != 0 {
		t.Fatalf("got %d %v", off, err)
	}
	if l.End() != 0 {
		t.Fatal("an empty append moved the end")
	}
}

func TestRecordTooLarge(t *testing.T) {
	l := open(t, memfs.New())
	defer l.Close()
	big := spindle.Record{Value: make([]byte, spindle.MaxRecordBytes+1)}
	if _, err := l.Append(ctx, big); !errors.Is(err, spindle.ErrRecordTooLarge) {
		t.Fatalf("got %v", err)
	}
	ok := spindle.Record{Key: []byte("k"), Value: make([]byte, spindle.MaxRecordBytes-1)}
	if _, err := l.Append(ctx, ok); err != nil {
		t.Fatalf("a record at the limit should fit: %v", err)
	}
	got, err := l.Read(0, 10, 1<<30)
	if err != nil || len(got) != 1 || len(got[0].Value) != spindle.MaxRecordBytes-1 {
		t.Fatalf("large record read back wrongly: %v %d", err, len(got))
	}
}

func TestSegmentsRollAndReadsSpanThem(t *testing.T) {
	fsys := memfs.New()
	l := open(t, fsys, small)
	defer l.Close()
	const n = 60
	appendN(t, l, 0, n)

	names, _ := fsys.List(dir)
	if len(names) < 4 {
		t.Fatalf("expected several segments, got %v", names)
	}
	checkRecords(t, readAll(t, l), 0, n)

	// Every starting point, including ones in the middle of a segment.
	for from := 0; from < n; from++ {
		got, err := l.Read(uint64(from), 1<<30, 1<<30)
		if err != nil {
			t.Fatalf("read from %d: %v", from, err)
		}
		checkRecords(t, got, from, n-from)
	}
}

func TestReadLimits(t *testing.T) {
	l := open(t, memfs.New(), small)
	defer l.Close()
	appendN(t, l, 0, 40)

	got, err := l.Read(5, 7, 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	checkRecords(t, got, 5, 7)

	// maxBytes stops the read, but at least one record always comes back.
	got, err = l.Read(5, 1000, 1)
	if err != nil || len(got) != 1 || got[0].Offset != 5 {
		t.Fatalf("maxBytes 1: %d records, %v", len(got), err)
	}
	got, err = l.Read(5, 1000, 100)
	if err != nil || len(got) < 2 || len(got) > 5 {
		t.Fatalf("maxBytes 100: %d records, %v", len(got), err)
	}
}

func TestReadBounds(t *testing.T) {
	l := open(t, memfs.New())
	defer l.Close()
	appendN(t, l, 0, 5)

	if got, err := l.Read(5, 10, 1<<20); err != nil || len(got) != 0 {
		t.Fatalf("reading at the end: %v %v", got, err)
	}
	if _, err := l.Read(6, 10, 1<<20); !errors.Is(err, spindle.ErrOffsetOutOfRange) {
		t.Fatalf("past the end: %v", err)
	}
}

func TestReopenKeepsEverything(t *testing.T) {
	fsys := memfs.New()
	l := open(t, fsys, small)
	appendN(t, l, 0, 30)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	l = open(t, fsys, small)
	defer l.Close()
	if l.End() != 30 || l.Recovery().TruncatedBytes != 0 {
		t.Fatalf("end %d, recovery %+v", l.End(), l.Recovery())
	}
	checkRecords(t, readAll(t, l), 0, 30)
	appendN(t, l, 30, 5) // appending continues at the right offset
	checkRecords(t, readAll(t, l), 0, 35)
}

func TestWaitWakesOnAppend(t *testing.T) {
	l := open(t, memfs.New())
	defer l.Close()

	woke := make(chan error, 1)
	go func() { woke <- l.Wait(ctx, 0) }()
	select {
	case <-woke:
		t.Fatal("Wait returned with nothing to read")
	case <-time.After(50 * time.Millisecond):
	}
	appendN(t, l, 0, 1)
	select {
	case err := <-woke:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Wait did not wake")
	}
}

func TestWaitHonoursContextAndClose(t *testing.T) {
	l := open(t, memfs.New())

	short, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	if err := l.Wait(short, 0); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}

	woke := make(chan error, 1)
	go func() { woke <- l.Wait(ctx, 0) }()
	time.Sleep(30 * time.Millisecond)
	l.Close()
	select {
	case err := <-woke:
		if !errors.Is(err, spindle.ErrClosed) {
			t.Fatalf("got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not wake a waiter")
	}
}

func TestAppendAfterClose(t *testing.T) {
	l := open(t, memfs.New())
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Append(ctx, rec(0)); !errors.Is(err, spindle.ErrClosed) {
		t.Fatalf("got %v", err)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("a second Close should be harmless: %v", err)
	}
}

func TestGroupCommitSharesFsyncs(t *testing.T) {
	fsys := memfs.New()
	l := open(t, fsys)
	defer l.Close()

	const writers, each = 32, 25
	var mu sync.Mutex
	seen := map[uint64]bool{}
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				off, err := l.Append(ctx, rec(w*each+i))
				if err != nil {
					t.Errorf("append: %v", err)
					return
				}
				mu.Lock()
				if seen[off] {
					t.Errorf("offset %d handed out twice", off)
				}
				seen[off] = true
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	st := l.Stats()
	if st.Appends != writers*each || st.Records != writers*each {
		t.Fatalf("stats: %+v", st)
	}
	if l.End() != writers*each {
		t.Fatalf("end %d", l.End())
	}
	if st.Syncs >= st.Appends {
		t.Fatalf("no batching: %d fsyncs for %d appends", st.Syncs, st.Appends)
	}
	t.Logf("%d appends shared %d fsyncs in %d writes", st.Appends, st.Syncs, st.Batches)
}

func TestRetentionDeletesOldSegments(t *testing.T) {
	fsys := memfs.New()
	l := open(t, fsys, small, func(o *spindle.Options) { o.RetentionBytes = 1000 })
	appendN(t, l, 0, 100)

	if l.Start() == 0 {
		t.Fatal("retention did not move the start")
	}
	start := l.Start()
	names, _ := fsys.List(dir)
	if len(names) > 6 {
		t.Fatalf("old segments were not deleted: %v", names)
	}
	if _, err := l.Read(0, 10, 1<<20); !errors.Is(err, spindle.ErrOffsetOutOfRange) {
		t.Fatalf("reading deleted data: %v", err)
	}
	got := readAll(t, l)
	checkRecords(t, got, int(start), 100-int(start))
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	l = open(t, fsys, small, func(o *spindle.Options) { o.RetentionBytes = 1000 })
	defer l.Close()
	if l.Start() != start || l.End() != 100 {
		t.Fatalf("after reopen: start %d end %d, want %d and 100", l.Start(), l.End(), start)
	}
}

func TestSyncIntervalReturnsBeforeSyncing(t *testing.T) {
	fsys := memfs.New()
	l := open(t, fsys, func(o *spindle.Options) {
		o.Sync = spindle.SyncInterval
		o.SyncEvery = 150 * time.Millisecond
	})
	defer l.Close()

	appendN(t, l, 0, 10)
	if l.Stats().Syncs != 0 {
		t.Fatal("SyncInterval fsynced before the interval")
	}
	deadline := time.Now().Add(2 * time.Second)
	for l.Stats().Syncs == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the background sync never ran")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// The same checks on the real disk.
func TestOnTheRealFilesystem(t *testing.T) {
	opts := spindle.Options{Dir: t.TempDir(), SegmentBytes: 300}
	l, err := spindle.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	appendN(t, l, 0, 50)
	checkRecords(t, readAll(t, l), 0, 50)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	l, err = spindle.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if l.End() != 50 {
		t.Fatalf("end %d", l.End())
	}
	checkRecords(t, readAll(t, l), 0, 50)
	appendN(t, l, 50, 3)
	rep, err := spindle.Verify(spindle.OSFS(), opts.Dir)
	if err != nil || !rep.OK() || rep.Records != 53 {
		t.Fatalf("verify: %+v %v", rep, err)
	}
}

func TestOpenNeedsADirectory(t *testing.T) {
	if _, err := spindle.Open(spindle.Options{}); err == nil {
		t.Fatal("Open with no Dir should fail")
	}
}
