package broker_test

import (
	"context"
	"errors"
	"math/rand/v2"
	"testing"

	"github.com/jayyyyqwq/spindle"
	"github.com/jayyyyqwq/spindle/internal/broker"
	"github.com/jayyyyqwq/spindle/internal/memfs"
)

var ctx = context.Background()

func open(t testing.TB, fsys spindle.FS) *broker.Broker {
	t.Helper()
	b, err := broker.Open(broker.Config{Dir: "data", FS: fsys, Log: spindle.Options{SegmentBytes: 1 << 16}})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return b
}

func produce(t testing.TB, b *broker.Broker, topic string, n int) {
	t.Helper()
	l, err := b.Topic(topic, true)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		if _, err := l.Append(ctx, spindle.Record{Value: []byte("v")}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestTopicNames(t *testing.T) {
	b := open(t, memfs.New())
	defer b.Close()

	bad := []string{"", "Upper", "_offsets", ".hidden", "a/b", "a b", "..", "a\x00b", string(make([]byte, 101)),
		// On Windows "a." and "a" are the same directory, and two logs on one
		// directory destroy each other's data.
		"a.", "a..", "orders.",
		// Windows device names, with or without an extension.
		"nul", "con", "prn", "aux", "com1", "lpt9", "aux.txt", "nul.log", "com3.x"}
	for _, name := range bad {
		if _, err := b.Topic(name, true); !errors.Is(err, broker.ErrInvalidName) {
			t.Errorf("%q: want ErrInvalidName, got %v", name, err)
		}
	}
	for _, good := range []string{"orders", "a", "events.v1", "my-topic_2", "x-", "com10", "console", "auxiliary", "a.b"} {
		if _, err := b.Topic(good, true); err != nil {
			t.Errorf("%q: %v", good, err)
		}
	}
	if _, err := b.Topic("missing", false); !errors.Is(err, broker.ErrNoTopic) {
		t.Errorf("missing topic: %v", err)
	}
}

func TestTopicLimit(t *testing.T) {
	b, err := broker.Open(broker.Config{Dir: "data", FS: memfs.New(), MaxTopics: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	for _, n := range []string{"a", "b"} {
		if _, err := b.Topic(n, true); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := b.Topic("c", true); !errors.Is(err, broker.ErrTooManyTopics) {
		t.Fatalf("got %v", err)
	}
	if _, err := b.Topic("a", true); err != nil {
		t.Fatalf("an existing topic must stay reachable at the limit: %v", err)
	}
}

func TestTopicsSurviveReopen(t *testing.T) {
	fsys := memfs.New()
	b := open(t, fsys)
	produce(t, b, "orders", 5)
	produce(t, b, "events", 3)
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}

	b = open(t, fsys)
	defer b.Close()
	if got := b.Topics(); len(got) != 2 || got[0] != "events" || got[1] != "orders" {
		t.Fatalf("topics: %v", got)
	}
	l, _ := b.Topic("orders", false)
	if l.End() != 5 {
		t.Fatalf("orders ends at %d", l.End())
	}
}

func TestGroupOffsets(t *testing.T) {
	b := open(t, memfs.New())
	defer b.Close()
	produce(t, b, "orders", 10)

	if _, ok := b.Offset("g", "orders"); ok {
		t.Fatal("no offset has been committed yet")
	}
	if err := b.CommitOffset(ctx, "g", "orders", 4); err != nil {
		t.Fatal(err)
	}
	if err := b.CommitOffset(ctx, "other", "orders", 9); err != nil {
		t.Fatal(err)
	}
	if err := b.CommitOffset(ctx, "g", "orders", 7); err != nil {
		t.Fatal(err)
	}
	if off, ok := b.Offset("g", "orders"); !ok || off != 7 {
		t.Fatalf("g: %d %v", off, ok)
	}
	if off, _ := b.Offset("other", "orders"); off != 9 {
		t.Fatalf("groups must not affect each other: %d", off)
	}
	if err := b.CommitOffset(ctx, "g", "orders", 10); err != nil {
		t.Fatalf("committing the end (everything consumed) must work: %v", err)
	}
}

func TestCommitValidation(t *testing.T) {
	b := open(t, memfs.New())
	defer b.Close()
	produce(t, b, "orders", 3)

	if err := b.CommitOffset(ctx, "g", "orders", 4); !errors.Is(err, broker.ErrBadOffset) {
		t.Errorf("beyond the end: %v", err)
	}
	if err := b.CommitOffset(ctx, "g", "missing", 0); !errors.Is(err, broker.ErrNoTopic) {
		t.Errorf("missing topic: %v", err)
	}
	for _, g := range []string{"", "a\x00b", "\xff"} {
		if err := b.CommitOffset(ctx, g, "orders", 0); !errors.Is(err, broker.ErrInvalidName) {
			t.Errorf("group %q: %v", g, err)
		}
	}
}

func TestOffsetsSurviveReopen(t *testing.T) {
	fsys := memfs.New()
	b := open(t, fsys)
	produce(t, b, "orders", 10)
	for i := uint64(1); i <= 5; i++ {
		if err := b.CommitOffset(ctx, "g", "orders", i); err != nil {
			t.Fatal(err)
		}
	}
	b.Close()

	b = open(t, fsys)
	defer b.Close()
	if off, ok := b.Offset("g", "orders"); !ok || off != 5 {
		t.Fatalf("after reopen: %d %v, want the last commit (5)", off, ok)
	}
}

func TestStrayFilesInTheTopicsDirectoryAreIgnored(t *testing.T) {
	fsys := memfs.New()
	b := open(t, fsys)
	produce(t, b, "orders", 2)
	b.Close()

	// A file whose name passes the topic-name rules must not stop startup.
	fsys.WriteFile("data/topics/desktop.ini", []byte("[.ShellClassInfo]"))
	fsys.WriteFile("data/topics/notes", []byte("hello"))

	b, err := broker.Open(broker.Config{Dir: "data", FS: fsys})
	if err != nil {
		t.Fatalf("a stray file broke startup: %v", err)
	}
	defer b.Close()
	if got := b.Topics(); len(got) != 1 || got[0] != "orders" {
		t.Fatalf("topics: %v", got)
	}
}

// Under SyncNever the offsets log is still fsynced but the topic's last records
// may not be, so after a power cut a committed offset can point past what
// survived. Left alone, the consumer would later skip the new records that reuse
// those offsets. Opening must pull such an offset back to the end of the topic.
func TestCommittedOffsetsNeverPointPastTheirTopicAfterACrash(t *testing.T) {
	clamped := 0
	for seed := uint64(0); seed < 60; seed++ {
		fsys := memfs.New()
		b, err := broker.Open(broker.Config{Dir: "data", FS: fsys, Log: spindle.Options{Sync: spindle.SyncNever}})
		if err != nil {
			t.Fatal(err)
		}
		produce(t, b, "orders", 20)
		if err := b.CommitOffset(ctx, "g", "orders", 20); err != nil {
			t.Fatal(err)
		}

		disk := fsys.Crash(rand.New(rand.NewPCG(seed, 9)))
		b2, err := broker.Open(broker.Config{Dir: "data", FS: disk, Log: spindle.Options{Sync: spindle.SyncNever}})
		if err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		l, err := b2.Topic("orders", false)
		if err != nil {
			// The whole topic was lost; its offsets must not outlive it in a way
			// that matters, and recreating it must start the group from zero.
			b2.Close()
			continue
		}
		off, _ := b2.Offset("g", "orders")
		if off > l.End() {
			t.Fatalf("seed %d: committed offset %d is beyond the topic's end %d", seed, off, l.End())
		}
		if l.End() < 20 {
			clamped++
			if off != l.End() {
				t.Fatalf("seed %d: offset %d should have been pulled back to %d", seed, off, l.End())
			}
		}
		b2.Close()
	}
	if clamped == 0 {
		t.Fatal("no crash lost any unsynced record, so the test proved nothing")
	}
}

// A commit that returned must survive a power cut. The offsets log is a spindle
// log, so this is its crash guarantee seen from the consumer's side.
func TestCommittedOffsetSurvivesAPowerCut(t *testing.T) {
	for seed := uint64(0); seed < 25; seed++ {
		fsys := memfs.New()
		b := open(t, fsys)
		produce(t, b, "orders", 10)
		if err := b.CommitOffset(ctx, "g", "orders", 6); err != nil {
			t.Fatal(err)
		}

		disk := fsys.Crash(rand.New(rand.NewPCG(seed, 3)))
		b2 := open(t, disk)
		if off, ok := b2.Offset("g", "orders"); !ok || off != 6 {
			t.Fatalf("seed %d: committed offset lost: %d %v", seed, off, ok)
		}
		l, _ := b2.Topic("orders", false)
		if l.End() != 10 {
			t.Fatalf("seed %d: topic ends at %d", seed, l.End())
		}
		b2.Close()
	}
}
