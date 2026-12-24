package spindle_test

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"path/filepath"
	"sort"
	"testing"

	"github.com/jayyyyqwq/spindle"
	"github.com/jayyyyqwq/spindle/internal/memfs"
)

// segmentFiles lists the segment files of the test log in offset order.
func segmentFiles(t testing.TB, fsys *memfs.FS) []string {
	t.Helper()
	names, err := fsys.List(dir)
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(names)
	for i := range names {
		names[i] = filepath.Join(dir, names[i])
	}
	return names
}

// healthyLog writes n records, closes the log, and returns the disk.
func healthyLog(t testing.TB, n int, mutate ...func(*spindle.Options)) *memfs.FS {
	t.Helper()
	fsys := memfs.New()
	l := open(t, fsys, mutate...)
	appendN(t, l, 0, n)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	return fsys
}

func appendToFile(t testing.TB, fsys *memfs.FS, name string, extra []byte) {
	t.Helper()
	data, ok := fsys.ReadFile(name)
	if !ok {
		t.Fatalf("no file %s", name)
	}
	fsys.WriteFile(name, append(data, extra...))
}

func TestTornTailIsCutOffAtOpen(t *testing.T) {
	fsys := healthyLog(t, 10)
	last := segmentFiles(t, fsys)[0]
	data, _ := fsys.ReadFile(last)
	appendToFile(t, fsys, last, data[:13]) // the start of a frame that never finished

	l := open(t, fsys)
	defer l.Close()
	if got := l.Recovery().TruncatedBytes; got != 13 {
		t.Fatalf("cut %d bytes, want 13", got)
	}
	checkRecords(t, readAll(t, l), 0, 10)
	appendN(t, l, 10, 3) // new records follow the intact ones
	checkRecords(t, readAll(t, l), 0, 13)
}

func TestZeroFilledTailIsCutOff(t *testing.T) {
	// Some filesystems extend a file's size before the data arrives, leaving zeros.
	fsys := healthyLog(t, 10)
	appendToFile(t, fsys, segmentFiles(t, fsys)[0], make([]byte, 4096))

	l := open(t, fsys)
	defer l.Close()
	if got := l.Recovery().TruncatedBytes; got != 4096 {
		t.Fatalf("cut %d bytes, want 4096", got)
	}
	checkRecords(t, readAll(t, l), 0, 10)
}

func TestGarbageTailIsCutOff(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for i := 0; i < 50; i++ {
		fsys := healthyLog(t, 10)
		junk := make([]byte, 1+rng.IntN(200))
		for j := range junk {
			junk[j] = byte(rng.IntN(256))
		}
		appendToFile(t, fsys, segmentFiles(t, fsys)[0], junk)

		l := open(t, fsys)
		checkRecords(t, readAll(t, l), 0, 10)
		l.Close()
	}
}

// This documents a limit rather than a strength: recovery cannot tell a torn
// tail from damage in the middle of the newest segment, so it keeps everything
// before the first bad record and drops what follows.
func TestDamageInTheNewestSegmentLosesWhatFollowsIt(t *testing.T) {
	fsys := healthyLog(t, 10)
	name := segmentFiles(t, fsys)[0]
	data, _ := fsys.ReadFile(name)
	data[len(data)/2] ^= 0xff
	fsys.WriteFile(name, data)

	l := open(t, fsys)
	defer l.Close()
	if l.Recovery().TruncatedBytes == 0 {
		t.Fatal("damage went unnoticed")
	}
	if l.End() >= 10 {
		t.Fatalf("records after the damage should be dropped, end is %d", l.End())
	}
	checkRecords(t, readAll(t, l), 0, int(l.End())) // what remains is intact
}

func TestCorruptionInASealedSegmentIsNeverReturnedAsData(t *testing.T) {
	fsys := healthyLog(t, 60, small)
	files := segmentFiles(t, fsys)
	if len(files) < 4 {
		t.Fatalf("expected several segments, got %d", len(files))
	}
	first, _ := fsys.ReadFile(files[0])
	first[len(first)/2] ^= 0x01
	fsys.WriteFile(files[0], first)

	l := open(t, fsys, small) // sealed segments are not scanned at Open
	defer l.Close()
	if l.End() != 60 {
		t.Fatalf("end %d", l.End())
	}
	if _, err := l.Read(0, 1<<30, 1<<30); !errors.Is(err, spindle.ErrCorrupt) {
		t.Fatalf("a read across the damage must fail with ErrCorrupt, got %v", err)
	}
	// Segments after the damage are still readable.
	tail, err := l.Read(55, 100, 1<<20)
	if err != nil {
		t.Fatalf("an undamaged segment became unreadable: %v", err)
	}
	checkRecords(t, tail, 55, 5)

	rep, err := spindle.Verify(fsys, dir)
	if err != nil || rep.OK() {
		t.Fatalf("verify should report the damage: %+v %v", rep, err)
	}
}

func TestRecordMissingFromASealedSegmentIsDetected(t *testing.T) {
	fsys := healthyLog(t, 60, small)
	files := segmentFiles(t, fsys)
	data, _ := fsys.ReadFile(files[0])

	// Cut the second frame out of the file: every checksum still passes.
	firstLen := 8 + int(uint32(data[0])|uint32(data[1])<<8|uint32(data[2])<<16|uint32(data[3])<<24)
	secondLen := 8 + int(uint32(data[firstLen])|uint32(data[firstLen+1])<<8|uint32(data[firstLen+2])<<16|uint32(data[firstLen+3])<<24)
	spliced := append(append([]byte(nil), data[:firstLen]...), data[firstLen+secondLen:]...)
	fsys.WriteFile(files[0], spliced)

	l := open(t, fsys, small)
	defer l.Close()
	if _, err := l.Read(0, 1<<30, 1<<30); !errors.Is(err, spindle.ErrCorrupt) {
		t.Fatalf("a gap in the offsets must be ErrCorrupt, got %v", err)
	}
	if rep, _ := spindle.Verify(fsys, dir); rep.OK() {
		t.Fatal("verify missed the gap")
	}
}

// An intact frame in the wrong place is not a torn write. Recovery must refuse
// to open rather than cut it off and call that a repair.
func TestFrameWithTheWrongOffsetFailsOpen(t *testing.T) {
	src := healthyLog(t, 5)
	srcData, _ := src.ReadFile(segmentFiles(t, src)[0])

	fsys := memfs.New()
	name := filepath.Join(dir, "00000000000000000100.log") // a segment that claims to start at 100
	fsys.WriteFile(name, srcData)                          // but whose first record says offset 0

	_, err := spindle.Open(spindle.Options{Dir: dir, FS: fsys})
	if !errors.Is(err, spindle.ErrCorrupt) {
		t.Fatalf("want ErrCorrupt, got %v", err)
	}
	if after, _ := fsys.ReadFile(name); !bytes.Equal(after, srcData) {
		t.Fatal("the file was modified although it should have been left alone")
	}
}

func TestVerifyReportsBadChecksumInNewestSegment(t *testing.T) {
	fsys := healthyLog(t, 20, small)
	files := segmentFiles(t, fsys)
	last := files[len(files)-1]
	data, _ := fsys.ReadFile(last)
	data[len(data)-1] ^= 1
	fsys.WriteFile(last, data)

	report, err := spindle.Verify(fsys, dir)
	if err != nil || report.OK() || report.TornTailBytes != 0 {
		t.Fatalf("bad checksum should be reported as corruption: %+v %v", report, err)
	}
	if after, _ := fsys.ReadFile(last); !bytes.Equal(after, data) {
		t.Fatal("verify altered the damaged segment")
	}
}

func TestVerifyDistinguishesTornTailsFromDamage(t *testing.T) {
	fsys := healthyLog(t, 20, small)
	rep, err := spindle.Verify(fsys, dir)
	if err != nil || !rep.OK() || rep.Records != 20 || rep.TornTailBytes != 0 || rep.FirstOffset != 0 || rep.NextOffset != 20 {
		t.Fatalf("healthy log: %+v %v", rep, err)
	}

	files := segmentFiles(t, fsys)
	appendToFile(t, fsys, files[len(files)-1], []byte{1, 2, 3})
	rep, err = spindle.Verify(fsys, dir)
	if err != nil || !rep.OK() || rep.TornTailBytes != 3 {
		t.Fatalf("a torn tail is expected after a crash, not a problem: %+v %v", rep, err)
	}
	// Verify must not change anything.
	if data, _ := fsys.ReadFile(files[len(files)-1]); len(data) == 0 {
		t.Fatal("verify emptied the file")
	}
}

// FuzzOpenArbitraryTail: whatever bytes follow the last good record, Open either
// recovers every earlier record or refuses with ErrCorrupt. It never panics,
// never loses the good records, and always leaves a log that accepts writes.
func FuzzOpenArbitraryTail(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{1, 2, 3})
	f.Add(make([]byte, 100))
	f.Add(bytes.Repeat([]byte{0xff}, 50))
	f.Fuzz(func(t *testing.T, tail []byte) {
		fsys := healthyLog(t, 3)
		appendToFile(t, fsys, segmentFiles(t, fsys)[0], tail)

		l, err := spindle.Open(spindle.Options{Dir: dir, FS: fsys, SegmentBytes: 1 << 20})
		if err != nil {
			if !errors.Is(err, spindle.ErrCorrupt) {
				t.Fatalf("open failed with something other than ErrCorrupt: %v", err)
			}
			return
		}
		defer l.Close()

		got, err := l.Read(0, 1<<20, 1<<30)
		if err != nil || len(got) < 3 {
			t.Fatalf("lost the good records: %d records, %v", len(got), err)
		}
		checkRecords(t, got[:3], 0, 3)
		if _, err := l.Append(ctx, rec(99)); err != nil {
			t.Fatalf("append after recovery: %v", err)
		}
		if rep, err := spindle.Verify(fsys, dir); err != nil || !rep.OK() || rep.TornTailBytes != 0 {
			t.Fatalf("verify: %+v %v", rep, err)
		}
	})
}
