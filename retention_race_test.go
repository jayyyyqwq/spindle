package spindle_test

import (
	"bytes"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jayyyyqwq/spindle"
	"github.com/jayyyyqwq/spindle/internal/memfs"
)

// Retention deletes old segments while readers may be inside them. A reader must
// either get its records, consecutive and intact, or ErrOffsetOutOfRange when
// the segment it wanted is gone. Anything else (garbage, a gap, ErrCorrupt, a
// panic, a data race under -race) is a bug.
func TestReadersDuringRetention(t *testing.T) {
	t.Run("simulated", func(t *testing.T) {
		l := open(t, memfs.New(), small, func(o *spindle.Options) { o.RetentionBytes = 1200 })
		checkReadersDuringRetention(t, l)
	})
	t.Run("disk", func(t *testing.T) {
		path := t.TempDir()
		l := open(t, spindle.OSFS(), small, func(o *spindle.Options) {
			o.Dir = path
			o.RetentionBytes = 1200
			o.Sync = spindle.SyncNever // exercise file lifetimes without per-record fsync
		})
		checkReadersDuringRetention(t, l)
	})
}

func checkReadersDuringRetention(t *testing.T, l *spindle.Log) {
	t.Helper()
	defer l.Close()
	appendN(t, l, 0, 1)

	var done atomic.Bool
	var reads, gone atomic.Int64
	var wg sync.WaitGroup
	defer func() {
		done.Store(true)
		wg.Wait()
	}()
	firstRead := make(chan struct{})
	var first sync.Once
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !done.Load() {
				from := l.Start()
				got, err := l.Read(from, 50, 1<<20)
				switch {
				case errors.Is(err, spindle.ErrOffsetOutOfRange):
					gone.Add(1) // retention moved the start under us
					continue
				case err != nil:
					t.Errorf("read from %d: %v", from, err)
					return
				}
				if len(got) == 0 {
					t.Errorf("nonempty log returned no records at offset %d", from)
					return
				}
				for i, e := range got {
					offset := from + uint64(i)
					want := rec(int(offset))
					if e.Offset != offset || !bytes.Equal(e.Key, want.Key) || !bytes.Equal(e.Value, want.Value) {
						t.Errorf("read from %d: record %d = %+v, want offset %d and original data", from, i, e, offset)
						return
					}
				}
				reads.Add(1)
				first.Do(func() { close(firstRead) })
			}
		}()
	}

	select {
	case <-firstRead:
	case <-time.After(5 * time.Second):
		t.Fatal("readers did not start")
	}
	appendN(t, l, 1, 599)
	done.Store(true)
	wg.Wait()

	if l.Start() == 0 {
		t.Fatal("retention never ran, so the test proved nothing")
	}
	checkRecords(t, readAll(t, l), int(l.Start()), int(l.End()-l.Start()))
	t.Logf("%d successful reads, %d lost the race to retention", reads.Load(), gone.Load())
}
