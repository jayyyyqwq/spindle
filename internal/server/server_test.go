package server_test

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jayyyyqwq/spindle"
	"github.com/jayyyyqwq/spindle/internal/broker"
	"github.com/jayyyyqwq/spindle/internal/memfs"
	"github.com/jayyyyqwq/spindle/internal/server"
)

func start(t *testing.T) (*httptest.Server, *broker.Broker) {
	t.Helper()
	b, err := broker.Open(broker.Config{Dir: "data", FS: memfs.New(), Log: spindle.Options{SegmentBytes: 1 << 16}})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(server.New(b, slog.New(slog.NewTextHandler(io.Discard, nil))))
	t.Cleanup(func() { srv.Close(); b.Close() })
	return srv, b
}

func do(t *testing.T, method, url, body string) (int, map[string]any) {
	t.Helper()
	req, _ := http.NewRequest(method, url, strings.NewReader(body))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func produce(t *testing.T, base, topic, body string) map[string]any {
	t.Helper()
	code, out := do(t, "POST", base+"/topics/"+topic+"/records", body)
	if code != 200 {
		t.Fatalf("produce: %d %v", code, out)
	}
	return out
}

func TestProduceAndFetch(t *testing.T) {
	srv, _ := start(t)
	out := produce(t, srv.URL, "orders", `{"records":[{"key":"a","value":"one"},{"key":"b","value":"two"}]}`)
	if out["first_offset"] != 0.0 || out["count"] != 2.0 || out["next_offset"] != 2.0 {
		t.Fatalf("produce response: %v", out)
	}
	out = produce(t, srv.URL, "orders", `{"records":[{"value":"three"}]}`)
	if out["first_offset"] != 2.0 {
		t.Fatalf("second produce: %v", out)
	}

	code, got := do(t, "GET", srv.URL+"/topics/orders/records?offset=1&max=10", "")
	if code != 200 {
		t.Fatalf("fetch: %d %v", code, got)
	}
	recs := got["records"].([]any)
	if len(recs) != 2 || got["next_offset"] != 3.0 || got["end_offset"] != 3.0 {
		t.Fatalf("fetch response: %v", got)
	}
	first := recs[0].(map[string]any)
	if first["offset"] != 1.0 || first["key"] != "b" || first["value"] != "two" {
		t.Fatalf("record: %v", first)
	}
	if _, err := time.Parse(time.RFC3339Nano, first["timestamp"].(string)); err != nil {
		t.Fatalf("timestamp: %v", err)
	}
}

func TestBase64RoundTripAndBinaryOutput(t *testing.T) {
	srv, _ := start(t)
	bin := base64.StdEncoding.EncodeToString([]byte{0xff, 0x00, 0xfe})
	produce(t, srv.URL, "bin", `{"encoding":"base64","records":[{"key":"","value":"`+bin+`"}]}`)

	_, got := do(t, "GET", srv.URL+"/topics/bin/records", "")
	rec := got["records"].([]any)[0].(map[string]any)
	if rec["encoding"] != "base64" || rec["value"] != bin {
		t.Fatalf("binary value should come back base64-encoded: %v", rec)
	}
}

func TestFetchDefaultsToTheStartAndHonoursMax(t *testing.T) {
	srv, _ := start(t)
	var recs []string
	for i := 0; i < 10; i++ {
		recs = append(recs, `{"value":"v"}`)
	}
	produce(t, srv.URL, "t", `{"records":[`+strings.Join(recs, ",")+`]}`)

	_, got := do(t, "GET", srv.URL+"/topics/t/records?max=3", "")
	if recs := got["records"].([]any); len(recs) != 3 || got["next_offset"] != 3.0 {
		t.Fatalf("got %v", got)
	}
}

func TestFetchEmptyAtEndAndLongPoll(t *testing.T) {
	srv, _ := start(t)
	produce(t, srv.URL, "t", `{"records":[{"value":"x"}]}`)

	_, got := do(t, "GET", srv.URL+"/topics/t/records?offset=1", "")
	if recs := got["records"].([]any); len(recs) != 0 || got["next_offset"] != 1.0 {
		t.Fatalf("reading at the end: %v", got)
	}

	// A long poll returns as soon as data arrives.
	done := make(chan map[string]any, 1)
	go func() {
		_, out := do(t, "GET", srv.URL+"/topics/t/records?offset=1&wait_ms=5000", "")
		done <- out
	}()
	time.Sleep(100 * time.Millisecond)
	began := time.Now()
	produce(t, srv.URL, "t", `{"records":[{"value":"late"}]}`)
	select {
	case out := <-done:
		if recs := out["records"].([]any); len(recs) != 1 {
			t.Fatalf("long poll returned %v", out)
		}
		if time.Since(began) > 2*time.Second {
			t.Fatal("the long poll did not return promptly")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("long poll never returned")
	}

	// And it gives up at its deadline.
	began = time.Now()
	_, out := do(t, "GET", srv.URL+"/topics/t/records?offset=2&wait_ms=150", "")
	if recs := out["records"].([]any); len(recs) != 0 || time.Since(began) < 100*time.Millisecond {
		t.Fatalf("expected an empty answer after the wait: %v after %v", out, time.Since(began))
	}
}

// A huge wait_ms used to wrap around to a negative duration, which meant no wait.
func TestHugeWaitIsClampedNotWrapped(t *testing.T) {
	srv, _ := start(t)
	produce(t, srv.URL, "t", `{"records":[{"value":"x"}]}`)

	done := make(chan map[string]any, 1)
	go func() {
		_, out := do(t, "GET", srv.URL+"/topics/t/records?offset=1&wait_ms=18446744073709551615", "")
		done <- out
	}()
	select {
	case <-done:
		t.Fatal("the request returned at once: wait_ms wrapped to no wait")
	case <-time.After(300 * time.Millisecond):
	}
	produce(t, srv.URL, "t", `{"records":[{"value":"y"}]}`)
	select {
	case out := <-done:
		if recs := out["records"].([]any); len(recs) != 1 {
			t.Fatalf("got %v", out)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the long poll did not return when data arrived")
	}
}

func TestErrors(t *testing.T) {
	srv, _ := start(t)
	produce(t, srv.URL, "t", `{"records":[{"value":"x"}]}`)

	tests := []struct {
		name         string
		method, path string
		body         string
		status       int
		code         string
	}{
		{"unknown topic", "GET", "/topics/nope/records", "", 404, "no_topic"},
		{"unknown topic info", "GET", "/topics/nope", "", 404, "no_topic"},
		{"bad topic name", "POST", "/topics/Bad_Name/records", `{"records":[{"value":"x"}]}`, 400, "invalid_name"},
		{"reserved topic name", "POST", "/topics/_offsets/records", `{"records":[{"value":"x"}]}`, 400, "invalid_name"},
		{"offset past the end", "GET", "/topics/t/records?offset=99", "", 416, "offset_out_of_range"},
		{"bad offset", "GET", "/topics/t/records?offset=abc", "", 400, "invalid_request"},
		{"max too big", "GET", "/topics/t/records?max=100000", "", 400, "invalid_request"},
		{"max zero", "GET", "/topics/t/records?max=0", "", 400, "invalid_request"},
		{"no records", "POST", "/topics/t/records", `{"records":[]}`, 400, "invalid_request"},
		{"bad encoding", "POST", "/topics/t/records", `{"encoding":"hex","records":[{"value":"x"}]}`, 400, "invalid_request"},
		{"bad base64", "POST", "/topics/t/records", `{"encoding":"base64","records":[{"value":"!!!"}]}`, 400, "invalid_request"},
		{"malformed JSON", "POST", "/topics/t/records", `{`, 400, "invalid_request"},
		{"unknown field", "POST", "/topics/t/records", `{"records":[{"value":"x"}],"extra":1}`, 400, "invalid_request"},
		{"trailing data", "POST", "/topics/t/records", `{"records":[{"value":"x"}]}{}`, 400, "invalid_request"},
		{"record too large", "POST", "/topics/t/records", `{"records":[{"value":"` + strings.Repeat("x", spindle.MaxRecordBytes+1) + `"}]}`, 413, "record_too_large"},
		{"no committed offset", "GET", "/groups/g/topics/t/offset", "", 404, "no_offset"},
		{"commit beyond the end", "PUT", "/groups/g/topics/t/offset", `{"offset":50}`, 416, "offset_out_of_range"},
		{"commit without offset", "PUT", "/groups/g/topics/t/offset", `{}`, 400, "invalid_request"},
		{"commit to missing topic", "PUT", "/groups/g/topics/nope/offset", `{"offset":0}`, 404, "no_topic"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			code, out := do(t, tc.method, srv.URL+tc.path, tc.body)
			if code != tc.status {
				t.Fatalf("want %d, got %d %v", tc.status, code, out)
			}
			if e, _ := out["error"].(map[string]any); e["code"] != tc.code {
				t.Fatalf("want error code %q, got %v", tc.code, out)
			}
		})
	}
}

func TestOversizedBodyIs413(t *testing.T) {
	srv, _ := start(t)
	big := `{"records":[{"value":"` + strings.Repeat("x", 9<<20) + `"}]}`
	code, _ := do(t, "POST", srv.URL+"/topics/t/records", big)
	if code != http.StatusRequestEntityTooLarge {
		t.Fatalf("got %d", code)
	}
}

func TestConsumerGroupOffsets(t *testing.T) {
	srv, _ := start(t)
	produce(t, srv.URL, "t", `{"records":[{"value":"a"},{"value":"b"},{"value":"c"}]}`)

	code, out := do(t, "PUT", srv.URL+"/groups/workers/topics/t/offset", `{"offset":2}`)
	if code != 200 || out["offset"] != 2.0 {
		t.Fatalf("commit: %d %v", code, out)
	}
	code, out = do(t, "GET", srv.URL+"/groups/workers/topics/t/offset", "")
	if code != 200 || out["offset"] != 2.0 {
		t.Fatalf("read back: %d %v", code, out)
	}
	if code, out := do(t, "PUT", srv.URL+"/groups/workers/topics/t/offset", `{"offset":0}`); code != 200 || out["offset"] != 0.0 {
		t.Fatalf("committing offset 0 (start over) must work: %d %v", code, out)
	}
}

func TestTopicsAndInfo(t *testing.T) {
	srv, _ := start(t)
	produce(t, srv.URL, "b", `{"records":[{"value":"x"}]}`)
	produce(t, srv.URL, "a", `{"records":[{"value":"x"},{"value":"y"}]}`)

	_, out := do(t, "GET", srv.URL+"/topics", "")
	if names := out["topics"].([]any); len(names) != 2 || names[0] != "a" || names[1] != "b" {
		t.Fatalf("topics: %v", out)
	}
	_, out = do(t, "GET", srv.URL+"/topics/a", "")
	if out["start"] != 0.0 || out["end"] != 2.0 {
		t.Fatalf("info: %v", out)
	}
	if code, _ := do(t, "GET", srv.URL+"/healthz", ""); code != 200 {
		t.Fatalf("healthz: %d", code)
	}
}
