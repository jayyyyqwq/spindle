// Package server is the HTTP interface to a broker.
//
//	GET  /healthz
//	GET  /topics
//	GET  /topics/{topic}                              start and end offsets
//	POST /topics/{topic}/records                      append, creating the topic if needed
//	GET  /topics/{topic}/records?offset=&max=&wait_ms= read, optionally waiting for data
//	PUT  /groups/{group}/topics/{topic}/offset        commit a consumer group's offset
//	GET  /groups/{group}/topics/{topic}/offset
package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/jayyyyqwq/spindle"
	"github.com/jayyyyqwq/spindle/internal/broker"
)

const (
	maxBody       = 8 << 20
	maxBatch      = 1000
	maxFetch      = 1000
	defaultFetch  = 100
	maxFetchBytes = 4 << 20
	maxWait       = 30 * time.Second
)

type server struct {
	b   *broker.Broker
	log *slog.Logger
}

// New returns the HTTP handler for b.
func New(b *broker.Broker, log *slog.Logger) http.Handler {
	s := &server{b: b, log: log}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /topics", s.listTopics)
	mux.HandleFunc("GET /topics/{topic}", s.topicInfo)
	mux.HandleFunc("POST /topics/{topic}/records", s.produce)
	mux.HandleFunc("GET /topics/{topic}/records", s.fetch)
	mux.HandleFunc("PUT /groups/{group}/topics/{topic}/offset", s.commit)
	mux.HandleFunc("GET /groups/{group}/topics/{topic}/offset", s.committed)
	return mux
}

func (s *server) listTopics(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"topics": s.b.Topics()})
}

func (s *server) topicInfo(w http.ResponseWriter, r *http.Request) {
	l, err := s.b.Topic(r.PathValue("topic"), false)
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]uint64{"start": l.Start(), "end": l.End()})
}

type wireRecord struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type produceBody struct {
	Records []wireRecord `json:"records"`
	// Encoding is "text" (the default: key and value are used as their UTF-8
	// bytes) or "base64".
	Encoding string `json:"encoding"`
}

func (s *server) produce(w http.ResponseWriter, r *http.Request) {
	var body produceBody
	if !decode(w, r, &body) {
		return
	}
	if len(body.Records) == 0 || len(body.Records) > maxBatch {
		writeError(w, http.StatusBadRequest, "invalid_request", "send between 1 and "+strconv.Itoa(maxBatch)+" records")
		return
	}
	if body.Encoding != "" && body.Encoding != "text" && body.Encoding != "base64" {
		writeError(w, http.StatusBadRequest, "invalid_request", `encoding must be "text" or "base64"`)
		return
	}

	recs := make([]spindle.Record, len(body.Records))
	for i, wr := range body.Records {
		key, err1 := decodeField(wr.Key, body.Encoding)
		value, err2 := decodeField(wr.Value, body.Encoding)
		if err := errors.Join(err1, err2); err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", "record "+strconv.Itoa(i)+": not valid base64")
			return
		}
		recs[i] = spindle.Record{Key: key, Value: value}
	}

	l, err := s.b.Topic(r.PathValue("topic"), true)
	if err != nil {
		s.fail(w, err)
		return
	}
	first, err := l.Append(r.Context(), recs...)
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"first_offset": first,
		"count":        len(recs),
		"next_offset":  first + uint64(len(recs)),
	})
}

func decodeField(s, encoding string) ([]byte, error) {
	if encoding == "base64" {
		return base64.StdEncoding.DecodeString(s)
	}
	return []byte(s), nil
}

type outRecord struct {
	Offset    uint64 `json:"offset"`
	Timestamp string `json:"timestamp"`
	Key       string `json:"key"`
	Value     string `json:"value"`
	// Encoding is "base64" when the key or value is not valid UTF-8 and had
	// to be encoded; otherwise it is left out and both are plain text.
	Encoding string `json:"encoding,omitempty"`
}

func toOut(e spindle.Entry) outRecord {
	o := outRecord{Offset: e.Offset, Timestamp: time.Unix(0, e.Timestamp).UTC().Format(time.RFC3339Nano)}
	if utf8.Valid(e.Key) && utf8.Valid(e.Value) {
		o.Key, o.Value = string(e.Key), string(e.Value)
	} else {
		o.Key = base64.StdEncoding.EncodeToString(e.Key)
		o.Value = base64.StdEncoding.EncodeToString(e.Value)
		o.Encoding = "base64"
	}
	return o
}

func (s *server) fetch(w http.ResponseWriter, r *http.Request) {
	l, err := s.b.Topic(r.PathValue("topic"), false)
	if err != nil {
		s.fail(w, err)
		return
	}
	q := r.URL.Query()
	offset, err := uintParam(q.Get("offset"), l.Start())
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "offset must be a non-negative integer")
		return
	}
	max, err := uintParam(q.Get("max"), defaultFetch)
	if err != nil || max < 1 || max > maxFetch {
		writeError(w, http.StatusBadRequest, "invalid_request", "max must be between 1 and "+strconv.Itoa(maxFetch))
		return
	}
	waitMS, err := uintParam(q.Get("wait_ms"), 0)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "wait_ms must be a non-negative integer")
		return
	}
	// Clamp before converting: a huge wait_ms would overflow the duration and wrap
	// to a negative one, which means no wait at all.
	wait := maxWait
	if waitMS < uint64(maxWait/time.Millisecond) {
		wait = time.Duration(waitMS) * time.Millisecond
	}

	entries, err := l.Read(offset, int(max), maxFetchBytes)
	if err == nil && len(entries) == 0 && wait > 0 {
		// Nothing yet: wait for data, then look again once.
		waitCtx, cancel := context.WithTimeout(r.Context(), wait)
		defer cancel()
		if werr := l.Wait(waitCtx, offset); werr == nil {
			entries, err = l.Read(offset, int(max), maxFetchBytes)
		} else if errors.Is(werr, spindle.ErrClosed) {
			err = werr
		}
	}
	if err != nil {
		s.fail(w, err)
		return
	}

	out := make([]outRecord, len(entries))
	next := offset
	for i, e := range entries {
		out[i] = toOut(e)
		next = e.Offset + 1
	}
	writeJSON(w, http.StatusOK, map[string]any{"records": out, "next_offset": next, "end_offset": l.End()})
}

type offsetBody struct {
	Offset *uint64 `json:"offset"`
}

func (s *server) commit(w http.ResponseWriter, r *http.Request) {
	var body offsetBody
	if !decode(w, r, &body) {
		return
	}
	if body.Offset == nil {
		writeError(w, http.StatusBadRequest, "invalid_request", `the body needs an "offset"`)
		return
	}
	if err := s.b.CommitOffset(r.Context(), r.PathValue("group"), r.PathValue("topic"), *body.Offset); err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]uint64{"offset": *body.Offset})
}

func (s *server) committed(w http.ResponseWriter, r *http.Request) {
	if !broker.ValidGroup(r.PathValue("group")) || !broker.ValidTopic(r.PathValue("topic")) {
		writeError(w, http.StatusBadRequest, "invalid_name", "invalid group or topic name")
		return
	}
	off, ok := s.b.Offset(r.PathValue("group"), r.PathValue("topic"))
	if !ok {
		writeError(w, http.StatusNotFound, "no_offset", "this group has not committed an offset for the topic")
		return
	}
	writeJSON(w, http.StatusOK, map[string]uint64{"offset": off})
}

// fail maps an error to a response. Unexpected errors are logged in full and
// reported without detail.
func (s *server) fail(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, broker.ErrInvalidName):
		writeError(w, http.StatusBadRequest, "invalid_name", err.Error())
	case errors.Is(err, broker.ErrNoTopic):
		writeError(w, http.StatusNotFound, "no_topic", "no such topic")
	case errors.Is(err, broker.ErrTooManyTopics):
		writeError(w, http.StatusConflict, "too_many_topics", err.Error())
	case errors.Is(err, broker.ErrBadOffset), errors.Is(err, spindle.ErrOffsetOutOfRange):
		writeError(w, http.StatusRequestedRangeNotSatisfiable, "offset_out_of_range", err.Error())
	case errors.Is(err, spindle.ErrRecordTooLarge):
		writeError(w, http.StatusRequestEntityTooLarge, "record_too_large", err.Error())
	case errors.Is(err, spindle.ErrFailed), errors.Is(err, spindle.ErrClosed):
		s.log.Error("log unavailable", "err", err)
		writeError(w, http.StatusServiceUnavailable, "unavailable", "the log is unavailable, restart the server")
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		writeError(w, http.StatusServiceUnavailable, "cancelled", "request cancelled or timed out")
	default:
		s.log.Error("request failed", "err", err)
		writeError(w, http.StatusInternalServerError, "internal", "internal error")
	}
}

func uintParam(raw string, def uint64) (uint64, error) {
	if raw == "" {
		return def, nil
	}
	return strconv.ParseUint(raw, 10, 64)
}

// decode reads one JSON object, rejecting unknown fields and trailing data.
func decode(w http.ResponseWriter, r *http.Request, dst any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.DisallowUnknownFields()
	err := dec.Decode(dst)
	if err == nil {
		if _, more := dec.Token(); !errors.Is(more, io.EOF) {
			err = errors.New("unexpected data after the JSON object")
		}
	}
	if err == nil {
		return true
	}
	var tooBig *http.MaxBytesError
	if errors.As(err, &tooBig) {
		writeError(w, http.StatusRequestEntityTooLarge, "too_large", "request body is too large")
		return false
	}
	writeError(w, http.StatusBadRequest, "invalid_request", "malformed JSON: "+err.Error())
	return false
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]any{"error": map[string]string{"code": code, "message": message}})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
