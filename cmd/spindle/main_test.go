package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jayyyyqwq/spindle"
)

func TestUsageErrors(t *testing.T) {
	var out, errOut bytes.Buffer
	if err := run(context.Background(), nil, &out, &errOut); err == nil {
		t.Error("no command should fail")
	}
	if err := run(context.Background(), []string{"nope"}, &out, &errOut); err == nil || !strings.Contains(err.Error(), "unknown command") {
		t.Errorf("unknown command: %v", err)
	}
	if err := run(context.Background(), []string{"serve", "-sync", "sometimes"}, &out, &errOut); err == nil || !strings.Contains(err.Error(), "-sync") {
		t.Errorf("bad -sync: %v", err)
	}
}

func TestVerifyReportsHealthyAndDamagedLogs(t *testing.T) {
	root := t.TempDir()
	topicDir := filepath.Join(root, "topics", "orders")
	l, err := spindle.Open(spindle.Options{Dir: topicDir, SegmentBytes: 200})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		if _, err := l.Append(context.Background(), spindle.Record{Value: []byte("some value")}); err != nil {
			t.Fatal(err)
		}
	}
	l.Close()

	if err := os.WriteFile(filepath.Join(root, "topics", "note.txt"), []byte("not a topic"), 0o644); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := verify([]string{"-dir", root}, &out); err != nil || !strings.Contains(out.String(), "topics/orders") ||
		!strings.Contains(out.String(), "ok") || strings.Contains(out.String(), "note.txt") {
		t.Fatalf("healthy: %v\n%s", err, out.String())
	}

	// Damage the middle of the oldest segment.
	files, _ := filepath.Glob(filepath.Join(topicDir, "*.log"))
	data, _ := os.ReadFile(files[0])
	data[len(data)/2] ^= 0xff
	if err := os.WriteFile(files[0], data, 0o644); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := verify([]string{"-dir", root}, &out); err == nil || !strings.Contains(out.String(), "PROBLEMS") {
		t.Fatalf("damaged: want an error and PROBLEMS, got %v\n%s", err, out.String())
	}
}
