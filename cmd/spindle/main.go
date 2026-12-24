// Command spindle runs the commit log server and checks log directories.
//
//	spindle serve  [-dir data] [-addr :9090] [-sync always|interval|never]
//	               [-segment-bytes N] [-retention-bytes N]
//	spindle verify [-dir data]    read every segment and report problems; exit 1 if any
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jayyyyqwq/spindle"
	"github.com/jayyyyqwq/spindle/internal/broker"
	"github.com/jayyyyqwq/spindle/internal/server"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "spindle:", err)
		os.Exit(1)
	}
}

const usage = "usage: spindle serve [flags] | spindle verify [-dir data]"

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	switch args[0] {
	case "serve":
		return serve(ctx, args[1:], stderr)
	case "verify":
		return verify(args[1:], stdout)
	default:
		return fmt.Errorf("unknown command %q\n%s", args[0], usage)
	}
}

func parseSync(s string) (spindle.SyncPolicy, error) {
	switch s {
	case "always":
		return spindle.SyncAlways, nil
	case "interval":
		return spindle.SyncInterval, nil
	case "never":
		return spindle.SyncNever, nil
	}
	return 0, fmt.Errorf("-sync must be always, interval or never, got %q", s)
}

func serve(ctx context.Context, args []string, stderr io.Writer) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	dir := fs.String("dir", "data", "directory for the logs")
	addr := fs.String("addr", ":9090", "address to listen on")
	syncFlag := fs.String("sync", "always", "when to fsync: always, interval or never")
	segmentBytes := fs.Int64("segment-bytes", 64<<20, "roll to a new segment file after this many bytes")
	retention := fs.Int64("retention-bytes", 0, "per topic: delete the oldest segments beyond this size (0 keeps everything)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	policy, err := parseSync(*syncFlag)
	if err != nil {
		return err
	}

	log := slog.New(slog.NewJSONHandler(stderr, nil))
	b, err := broker.Open(broker.Config{
		Dir: *dir,
		Log: spindle.Options{Sync: policy, SegmentBytes: *segmentBytes, RetentionBytes: *retention},
	})
	if err != nil {
		return err
	}
	defer b.Close()

	srv := &http.Server{
		Addr:              *addr,
		Handler:           server.New(b, log),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      60 * time.Second, // longer than the longest long poll
		IdleTimeout:       60 * time.Second,
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	log.Info("listening", "addr", *addr, "dir", *dir, "sync", *syncFlag, "topics", b.Topics())

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	log.Info("shutting down")
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return srv.Shutdown(shutdown)
}

func verify(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("verify", flag.ContinueOnError)
	dir := fs.String("dir", "data", "directory holding the logs")
	if err := fs.Parse(args); err != nil {
		return err
	}
	disk := spindle.OSFS()

	var logs []string
	topics, err := disk.ListDirs(*dir + "/topics")
	if err != nil {
		return fmt.Errorf("read %s/topics: %w", *dir, err)
	}
	for _, t := range topics {
		logs = append(logs, "topics/"+t)
	}
	if _, err := disk.List(*dir + "/_offsets"); err == nil {
		logs = append(logs, "_offsets")
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("read %s/_offsets: %w", *dir, err)
	}

	bad := 0
	for _, name := range logs {
		rep, err := spindle.Verify(disk, *dir+"/"+name)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		status := "ok"
		if !rep.OK() {
			status = "PROBLEMS"
			bad++
		}
		fmt.Fprintf(stdout, "%-24s %s  segments=%d records=%d offsets=[%d,%d)", name, status, rep.Segments, rep.Records, rep.FirstOffset, rep.NextOffset)
		if rep.TornTailBytes > 0 {
			fmt.Fprintf(stdout, "  torn-tail=%dB (cut at next start)", rep.TornTailBytes)
		}
		fmt.Fprintln(stdout)
		for _, p := range rep.Problems {
			fmt.Fprintln(stdout, "    "+strings.TrimSpace(p))
		}
	}
	if len(logs) == 0 {
		fmt.Fprintln(stdout, "no logs found")
	}
	if bad > 0 {
		return fmt.Errorf("%d log(s) have problems", bad)
	}
	return nil
}
