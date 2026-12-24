package memfs

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"testing"

	"github.com/jayyyyqwq/spindle"
)

// writeFile creates a file holding data. syncData fsyncs the file; syncDirs makes
// the directory entries (the file in d, and d itself) durable.
func writeFile(t *testing.T, f *FS, name string, data []byte, syncData, syncDirs bool) spindle.File {
	t.Helper()
	if err := f.MkdirAll("d"); err != nil {
		t.Fatal(err)
	}
	h, err := f.Open(name, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}
	if syncData {
		if err := h.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	if syncDirs {
		for _, d := range []string{"d", "."} {
			if err := f.SyncDir(d); err != nil {
				t.Fatal(err)
			}
		}
	}
	return h
}

func TestSyncedDataSurvivesEveryCrash(t *testing.T) {
	data := bytes.Repeat([]byte("durable!"), 400)
	for seed := uint64(0); seed < 200; seed++ {
		f := New()
		writeFile(t, f, "d/a", data, true, true)
		after := f.Crash(rand.New(rand.NewPCG(seed, 1)))
		got, ok := after.ReadFile("d/a")
		if !ok || !bytes.Equal(got, data) {
			t.Fatalf("seed %d: synced data changed (present=%v, %d bytes)", seed, ok, len(got))
		}
	}
}

func TestUnsyncedDataIsSometimesKeptSometimesLost(t *testing.T) {
	data := bytes.Repeat([]byte("volatile"), 400)
	cleanPrefix, short, torn := 0, 0, 0
	for seed := uint64(0); seed < 400; seed++ {
		f := New()
		writeFile(t, f, "d/a", data, false, true)
		after := f.Crash(rand.New(rand.NewPCG(seed, 2)))
		got, _ := after.ReadFile("d/a")
		if len(got) > len(data) {
			t.Fatalf("seed %d: the file grew to %d bytes from %d", seed, len(got), len(data))
		}
		switch {
		case len(got) > 0 && bytes.HasPrefix(data, got):
			cleanPrefix++ // part of the write survived intact
		case len(got) > 0:
			torn++ // the last sector is garbage
		}
		if len(got) < len(data)/2 {
			short++
		}
	}
	if cleanPrefix == 0 || short == 0 || torn == 0 {
		t.Fatalf("the model should produce clean prefixes, short files and torn tails, got %d, %d, %d",
			cleanPrefix, short, torn)
	}
}

func TestAnUnsyncedDirectoryEntryCanVanish(t *testing.T) {
	present, absent := 0, 0
	for seed := uint64(0); seed < 100; seed++ {
		f := New()
		writeFile(t, f, "d/a", []byte("x"), true, false) // the data is durable but the name is not
		after := f.Crash(rand.New(rand.NewPCG(seed, 3)))
		if _, ok := after.ReadFile("d/a"); ok {
			present++
		} else {
			absent++
		}
	}
	if present == 0 || absent == 0 {
		t.Fatalf("a file whose directory was never synced should sometimes vanish: present=%d absent=%d", present, absent)
	}
}

func TestAnUnsyncedDirectoryCanTakeItsContentsWithIt(t *testing.T) {
	gone := 0
	for seed := uint64(0); seed < 100; seed++ {
		f := New()
		if err := f.MkdirAll("top/sub"); err != nil {
			t.Fatal(err)
		}
		h, _ := f.Open("top/sub/f", true)
		_, _ = h.WriteAt([]byte("x"), 0)
		_ = h.Sync()
		_ = f.SyncDir("top/sub") // the file's entry is durable, but "sub" itself is not
		after := f.Crash(rand.New(rand.NewPCG(seed, 4)))
		if _, ok := after.ReadFile("top/sub/f"); !ok {
			gone++
		}
	}
	if gone == 0 {
		t.Fatal("a directory that was never synced into its parent should sometimes vanish with its files")
	}
}

func TestFailAfterKillsTheNthOperationAndEverythingAfter(t *testing.T) {
	f := New()
	if err := f.MkdirAll("d"); err != nil {
		t.Fatal(err)
	}
	f.FailAfter(3)
	h, err := f.Open("d/a", true) // op 1: the creation
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.WriteAt([]byte("x"), 0); err != nil { // op 2
		t.Fatal(err)
	}
	if err := h.Sync(); !errors.Is(err, ErrInjected) { // op 3: fails
		t.Fatalf("want ErrInjected, got %v", err)
	}
	if _, err := h.WriteAt([]byte("y"), 0); !errors.Is(err, ErrInjected) {
		t.Fatalf("calls after the fault must fail too, got %v", err)
	}
	if !f.Dead() {
		t.Fatal("not dead")
	}
}

// After a failed fsync the kernel drops the dirty pages. A later successful fsync
// must not make them durable.
func TestAFailedSyncLosesThePagesForGood(t *testing.T) {
	f := New()
	h := writeFile(t, f, "d/a", []byte("AAAAAAAA"), true, true)
	if _, err := h.WriteAt([]byte("BBBBBBBB"), 8); err != nil {
		t.Fatal(err)
	}

	f.FailSyncs(errors.New("disk on fire"))
	if err := h.Sync(); err == nil {
		t.Fatal("sync should have failed")
	}
	f.FailSyncs(nil)
	if err := h.Sync(); err != nil {
		t.Fatal(err)
	}

	for seed := uint64(0); seed < 50; seed++ {
		after := f.Crash(rand.New(rand.NewPCG(seed, 5)))
		got, _ := after.ReadFile("d/a")
		if bytes.Contains(got, []byte("B")) {
			t.Fatalf("seed %d: data from a failed fsync became durable: %q", seed, got)
		}
		if !bytes.HasPrefix(got, []byte("AAAAAAAA")) {
			t.Fatalf("seed %d: earlier synced data was damaged: %q", seed, got)
		}
	}
}

func TestLockAndListDirs(t *testing.T) {
	f := New()
	if err := f.MkdirAll("root/a"); err != nil {
		t.Fatal(err)
	}
	if err := f.MkdirAll("root/b"); err != nil {
		t.Fatal(err)
	}
	writeFile(t, f, "root/file", []byte("x"), false, false)

	dirs, err := f.ListDirs("root")
	if err != nil || len(dirs) != 2 || dirs[0] != "a" || dirs[1] != "b" {
		t.Fatalf("ListDirs: %v %v (files must be left out)", dirs, err)
	}

	unlock, err := f.Lock("root/a")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Lock("root/a"); !errors.Is(err, spindle.ErrLocked) {
		t.Fatalf("second lock: %v", err)
	}
	if _, err := f.Lock("root/b"); err != nil {
		t.Fatalf("a different directory should lock fine: %v", err)
	}
	_ = unlock()
	if _, err := f.Lock("root/a"); err != nil {
		t.Fatalf("after unlock: %v", err)
	}
	// A rebooted machine holds no locks.
	if _, err := f.Crash(rand.New(rand.NewPCG(1, 1))).Lock("root/a"); err != nil {
		t.Fatalf("a crashed filesystem must start unlocked: %v", err)
	}
}
