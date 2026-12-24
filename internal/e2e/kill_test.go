// Package e2e runs the real spindle binary and kills it on purpose.
package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const (
	clients  = 8
	batches  = 1500 // per client
	minKills = 10
)

func buildServer(t *testing.T) string {
	t.Helper()
	name := "spindle"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	bin := filepath.Join(t.TempDir(), name)
	if out, err := exec.Command("go", "build", "-o", bin, "../../cmd/spindle").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	return bin
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

type proc struct {
	bin, dir, addr string
	cmd            *exec.Cmd
}

// start launches the server and waits until it answers. It returns an error
// rather than failing the test because the killer goroutine calls it.
func (p *proc) start() error {
	cmd := exec.Command(p.bin, "serve", "-dir", p.dir, "-addr", p.addr, "-sync", "always", "-segment-bytes", "65536")
	if err := cmd.Start(); err != nil {
		return err
	}
	p.cmd = cmd
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if resp, err := http.Get("http://" + p.addr + "/healthz"); err == nil {
			resp.Body.Close()
			return nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	return errors.New("server did not become healthy")
}

func (p *proc) kill() {
	_ = p.cmd.Process.Kill()
	_, _ = p.cmd.Process.Wait()
}

type wireRecord struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// produce retries one batch until the server acknowledges it. A retry after a
// lost response can write the batch twice; the test counts those.
func produce(ctx context.Context, base string, recs []wireRecord) (first uint64, err error) {
	body, _ := json.Marshal(map[string]any{"records": recs})
	client := &http.Client{Timeout: 3 * time.Second}
	for ctx.Err() == nil {
		resp, err := client.Post(base+"/topics/events/records", "application/json", bytes.NewReader(body))
		if err != nil {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		switch {
		case resp.StatusCode == http.StatusOK:
			var out struct {
				First uint64 `json:"first_offset"`
			}
			if err := json.Unmarshal(raw, &out); err != nil {
				return 0, err
			}
			return out.First, nil
		case resp.StatusCode >= 500:
			time.Sleep(20 * time.Millisecond)
		default:
			return 0, fmt.Errorf("unexpected %d: %s", resp.StatusCode, raw)
		}
	}
	return 0, ctx.Err()
}

type fetched struct {
	Offset uint64 `json:"offset"`
	Key    string `json:"key"`
	Value  string `json:"value"`
}

func fetchAll(t *testing.T, base string) []fetched {
	t.Helper()
	var all []fetched
	for next := uint64(0); ; {
		resp, err := http.Get(fmt.Sprintf("%s/topics/events/records?offset=%d&max=1000", base, next))
		if err != nil {
			t.Fatal(err)
		}
		var out struct {
			Records []fetched `json:"records"`
			Next    uint64    `json:"next_offset"`
		}
		err = json.NewDecoder(resp.Body).Decode(&out)
		resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if len(out.Records) == 0 {
			return all
		}
		all = append(all, out.Records...)
		next = out.Next
	}
}

// TestKillingTheServerNeverLosesAnAcknowledgedRecord hard-kills the server while
// clients write, restarts it, and at the end checks that every record the
// server acknowledged is in the log at exactly the offset it was given.
//
// A kill ends the process, not the machine: this proves nothing about a power
// cut (internal/memfs and the crash tests do that).
func TestKillingTheServerNeverLosesAnAcknowledgedRecord(t *testing.T) {
	if testing.Short() {
		t.Skip("kill test is slow")
	}
	p := &proc{bin: buildServer(t), dir: t.TempDir(), addr: freeAddr(t)}
	if err := p.start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.kill() })
	base := "http://" + p.addr
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	var kills atomic.Int64
	stop := make(chan struct{})
	killerDone := make(chan struct{})
	killerErr := make(chan error, 1)
	go func() {
		defer close(killerDone)
		rng := rand.New(rand.NewPCG(3, 4))
		for {
			select {
			case <-stop:
				return
			case <-time.After(time.Duration(60+rng.IntN(120)) * time.Millisecond):
			}
			p.kill()
			kills.Add(1)
			if err := p.start(); err != nil {
				killerErr <- err
				return
			}
		}
	}()

	// Every acknowledged record: offset -> value.
	var mu sync.Mutex
	acked := map[uint64]string{}
	var wg sync.WaitGroup
	errs := make(chan error, clients)
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for b := 0; b < batches; b++ {
				n := 1 + b%3
				recs := make([]wireRecord, n)
				for i := range recs {
					recs[i] = wireRecord{Key: fmt.Sprintf("c%d", c), Value: fmt.Sprintf("c%d-b%d-r%d", c, b, i)}
				}
				first, err := produce(ctx, base, recs)
				if err != nil {
					errs <- err
					return
				}
				mu.Lock()
				for i, r := range recs {
					off := first + uint64(i)
					if prev, taken := acked[off]; taken {
						// An acknowledged offset was handed out again: the first
						// record at it was lost and the offset reused. Overwriting
						// the map entry would hide exactly that.
						mu.Unlock()
						errs <- fmt.Errorf("offset %d was acknowledged twice (%q, then %q)", off, prev, r.Value)
						return
					}
					acked[off] = r.Value
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	close(stop)
	<-killerDone
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	select {
	case err := <-killerErr:
		t.Fatalf("could not restart the server: %v", err)
	default:
	}

	// One last restart, so that what is checked is what recovery produces.
	p.kill()
	if err := p.start(); err != nil {
		t.Fatal(err)
	}
	log := fetchAll(t, base)

	for i, r := range log {
		if r.Offset != uint64(i) {
			t.Fatalf("record %d has offset %d: the offsets are not consecutive", i, r.Offset)
		}
	}
	for off, want := range acked {
		if off >= uint64(len(log)) {
			t.Fatalf("ACKNOWLEDGED offset %d is past the end of the log (%d records)", off, len(log))
		}
		if log[off].Value != want {
			t.Fatalf("ACKNOWLEDGED offset %d holds %q, want %q", off, log[off].Value, want)
		}
	}

	seen := map[string]int{}
	for _, r := range log {
		seen[r.Value]++
	}
	duplicates := 0
	for _, n := range seen {
		duplicates += n - 1
	}
	t.Logf("%d acknowledged records, %d in the log, %d server kills, %d duplicates from retries after a lost response",
		len(acked), len(log), kills.Load(), duplicates)
	if kills.Load() < minKills {
		t.Fatalf("only %d kills: the workload finished too fast to prove anything", kills.Load())
	}

	// The data on disk must pass a full verification too.
	p.kill()
	out, err := exec.Command(p.bin, "verify", "-dir", p.dir).CombinedOutput()
	if err != nil {
		t.Fatalf("spindle verify failed: %v\n%s", err, out)
	}
	if strings.Contains(string(out), "PROBLEMS") {
		t.Fatalf("verify reported problems:\n%s", out)
	}
}
