// Package spindle is an append-only commit log, the storage layer of a
// Kafka-style broker: records get consecutive offsets, are checksummed, are
// grouped into segment files, and survive a crash.
//
// Durability is a policy. With SyncAlways, Append returns only after the
// records are fsynced, and concurrent appends share fsyncs (group commit).
// A crash may leave a half-written record at the end of the newest segment;
// Open finds it by checksum and cuts it off, and everything that was
// acknowledged is intact.
package spindle

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// SyncPolicy says when appended records are fsynced.
type SyncPolicy int

const (
	// SyncAlways fsyncs before Append returns. Concurrent appends are batched
	// so that one fsync covers many of them.
	SyncAlways SyncPolicy = iota
	// SyncInterval returns once the records are written and fsyncs in the
	// background every SyncEvery. A crash can lose up to that much.
	SyncInterval
	// SyncNever leaves flushing to the operating system.
	SyncNever
)

// Options configure a Log. Only Dir is required.
type Options struct {
	Dir string
	FS  FS // the real disk by default

	SegmentBytes    int64         // roll to a new file after this many bytes; 64 MiB
	IndexEveryBytes int           // one sparse index entry per this much data; 4096
	Sync            SyncPolicy    // SyncAlways
	SyncEvery       time.Duration // for SyncInterval; 100 ms
	MaxBatchBytes   int           // stop gathering appends into one write at this size; 4 MiB
	RetentionBytes  int64         // delete the oldest segments beyond this total; 0 keeps everything

	Now func() time.Time // for record timestamps; time.Now
}

func (o Options) withDefaults() Options {
	if o.FS == nil {
		o.FS = OSFS()
	}
	if o.SegmentBytes <= 0 {
		o.SegmentBytes = 64 << 20
	}
	if o.IndexEveryBytes <= 0 {
		o.IndexEveryBytes = 4096
	}
	if o.SyncEvery <= 0 {
		o.SyncEvery = 100 * time.Millisecond
	}
	if o.MaxBatchBytes <= 0 {
		o.MaxBatchBytes = 4 << 20
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return o
}

// Record is what a caller appends.
type Record struct {
	Key   []byte
	Value []byte
}

// Recovery says what Open found and repaired.
type Recovery struct {
	Segments       int
	TruncatedBytes int64 // bytes cut from the end of the newest segment
}

// Stats counts work since Open.
type Stats struct {
	Appends int64 // Append calls that were committed
	Records int64
	Batches int64 // writes to disk; fewer than Appends when group commit helps
	Syncs   int64 // fsyncs of the active segment
	Bytes   int64
}

type request struct {
	recs  []Record
	first uint64
	err   error
	done  chan struct{}
}

// Log is an append-only log. It is safe for concurrent use.
type Log struct {
	opts Options
	fs   FS

	mu      sync.RWMutex // guards segs, start, end, waiters
	segs    []*segment
	start   uint64 // oldest retained offset
	end     uint64 // one past the newest offset readers may see
	waiters chan struct{}

	closeMu sync.RWMutex // held shared by Append while it queues a request
	closed  bool
	reqs    chan *request
	done    chan struct{} // closed when the committer has stopped
	stopSyn chan struct{}
	synWG   sync.WaitGroup

	// Owned by the committer goroutine.
	active     *segment
	nextOffset uint64
	scratch    []byte

	failed   atomic.Pointer[error]
	recovery Recovery

	unlock        func() error // releases the directory lock, if the FS has one
	pendingRemove []string     // segment files retention could not delete yet (committer only)

	appends, records, batches, syncs, bytes atomic.Int64
}

// Open opens the log in opts.Dir, creating it if needed, and recovers from an
// interrupted write if the previous run did not shut down cleanly.
func Open(opts Options) (*Log, error) {
	if opts.Dir == "" {
		return nil, errors.New("spindle: Options.Dir is required")
	}
	opts = opts.withDefaults()
	l := &Log{
		opts:    opts,
		fs:      opts.FS,
		reqs:    make(chan *request, 1024),
		done:    make(chan struct{}),
		stopSyn: make(chan struct{}),
		waiters: make(chan struct{}),
	}
	if err := makeDirDurable(l.fs, opts.Dir); err != nil {
		return nil, fmt.Errorf("spindle: create %s: %w", opts.Dir, err)
	}
	// Take the lock before reading anything: a second log on this directory would
	// assign the same offsets and overwrite the first one's bytes.
	if locker, ok := l.fs.(Locker); ok {
		unlock, err := locker.Lock(opts.Dir)
		if err != nil {
			return nil, fmt.Errorf("spindle: lock %s: %w", opts.Dir, err)
		}
		l.unlock = unlock
	}
	if err := l.load(); err != nil {
		l.closeFiles()
		if l.unlock != nil {
			_ = l.unlock()
		}
		return nil, err
	}

	go l.committer()
	if opts.Sync == SyncInterval {
		l.synWG.Add(1)
		go l.syncer()
	}
	return l, nil
}

// load finds the segments on disk and recovers the newest one.
func (l *Log) load() error {
	names, err := l.fs.List(l.opts.Dir)
	if err != nil {
		return fmt.Errorf("spindle: list %s: %w", l.opts.Dir, err)
	}
	var bases []uint64
	for _, n := range names {
		if base, ok := parseSegmentName(n); ok {
			bases = append(bases, base)
		}
	}
	sort.Slice(bases, func(i, j int) bool { return bases[i] < bases[j] })

	if len(bases) == 0 {
		seg, err := l.createSegment(0)
		if err != nil {
			return err
		}
		l.segs = []*segment{seg}
		l.active, l.nextOffset = seg, 0
		return nil
	}

	for i, base := range bases {
		f, err := l.fs.Open(join(l.opts.Dir, segmentName(base)), false)
		if err != nil {
			return fmt.Errorf("spindle: open segment %d: %w", base, err)
		}
		size, err := f.Size()
		if err != nil {
			f.Close()
			return err
		}
		seg := &segment{base: base, name: segmentName(base), f: f, size: size}
		seg.committed.Store(size)
		l.segs = append(l.segs, seg)

		if i < len(bases)-1 {
			// Sealed: it ends where the next one starts. Its index is built
			// on first read, which also checks it.
			seg.next = bases[i+1]
			continue
		}
		if err := l.recoverActive(seg); err != nil {
			return err
		}
	}
	l.recovery.Segments = len(l.segs)
	l.start = l.segs[0].base
	l.end = l.nextOffset
	return nil
}

// recoverActive scans the newest segment, keeps every good frame, and cuts off
// whatever follows the last one. That tail is either a write the crash
// interrupted or garbage, and was never acknowledged either way.
func (l *Log) recoverActive(seg *segment) error {
	var last int64 = -int64(l.opts.IndexEveryBytes)
	end, next, stop, err := scan(seg.f, seg.size, seg.base, func(e Entry, pos int64) {
		if pos-last >= int64(l.opts.IndexEveryBytes) {
			seg.idx = append(seg.idx, indexEntry{e.Offset, pos})
			last = pos
		}
	})
	if err != nil {
		return fmt.Errorf("spindle: scan %s: %w", seg.name, err)
	}
	if errors.Is(stop, errOffsetMismatch) {
		// An intact frame in the wrong place is not a torn write. Do not cut it.
		return fmt.Errorf("%w: segment %s", stop, seg.name)
	}
	if end < seg.size {
		if err := seg.f.Truncate(end); err != nil {
			return fmt.Errorf("spindle: cut torn tail of %s: %w", seg.name, err)
		}
		if err := seg.f.Sync(); err != nil {
			return fmt.Errorf("spindle: sync %s: %w", seg.name, err)
		}
		l.recovery.TruncatedBytes = seg.size - end
	}
	seg.size, seg.next, seg.built = end, next, true
	seg.committed.Store(end)
	l.active, l.nextOffset = seg, next
	return nil
}

// createSegment makes a new empty segment file and makes its existence durable
// before anything is written to it. Without the directory sync a crash could
// lose the file after records in it were acknowledged.
func (l *Log) createSegment(base uint64) (*segment, error) {
	name := segmentName(base)
	f, err := l.fs.Open(join(l.opts.Dir, name), true)
	if err != nil {
		return nil, fmt.Errorf("spindle: create segment %s: %w", name, err)
	}
	if err := l.fs.SyncDir(l.opts.Dir); err != nil {
		f.Close()
		return nil, fmt.Errorf("spindle: sync directory: %w", err)
	}
	seg := &segment{base: base, name: name, f: f, next: base, built: true}
	return seg, nil
}

// Recovery reports what Open repaired.
func (l *Log) Recovery() Recovery { return l.recovery }

// Stats returns counters since Open.
func (l *Log) Stats() Stats {
	return Stats{l.appends.Load(), l.records.Load(), l.batches.Load(), l.syncs.Load(), l.bytes.Load()}
}

// Start is the oldest offset still retained.
func (l *Log) Start() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.start
}

// End is one past the newest offset readers can see: the offset the next
// appended record will get.
func (l *Log) End() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.end
}

// Append writes records and returns the offset of the first one; the rest
// follow consecutively. With SyncAlways it returns after they are fsynced.
//
// If ctx ends first, Append returns ctx.Err(), but the records may still be
// written: an error from a cancelled Append says nothing about whether they
// landed. Any other error means they are not acknowledged, and ErrFailed means
// the log must be reopened.
func (l *Log) Append(ctx context.Context, recs ...Record) (uint64, error) {
	if len(recs) == 0 {
		return l.End(), nil
	}
	for _, r := range recs {
		if len(r.Key)+len(r.Value) > MaxRecordBytes {
			return 0, ErrRecordTooLarge
		}
	}
	if p := l.failed.Load(); p != nil {
		return 0, fmt.Errorf("%w: %v", ErrFailed, *p)
	}

	req := &request{recs: recs, done: make(chan struct{})}
	l.closeMu.RLock()
	if l.closed {
		l.closeMu.RUnlock()
		return 0, ErrClosed
	}
	select {
	case l.reqs <- req:
		l.closeMu.RUnlock()
	case <-ctx.Done():
		l.closeMu.RUnlock()
		return 0, ctx.Err()
	}

	select {
	case <-req.done:
		return req.first, req.err
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// committer is the only goroutine that writes. It gathers whatever appends are
// waiting, writes them with one call and, under SyncAlways, one fsync, then
// releases all of them. While it is busy fsyncing, new appends pile up, so the
// batch grows with the load: that is group commit.
func (l *Log) committer() {
	defer close(l.done)
	for req := range l.reqs {
		batch := []*request{req}
		size := batchBytes(req)
	gather:
		for size < l.opts.MaxBatchBytes {
			select {
			case next, ok := <-l.reqs:
				if !ok {
					break gather
				}
				batch = append(batch, next)
				size += batchBytes(next)
			default:
				break gather
			}
		}

		err := l.commit(batch)
		for _, r := range batch {
			r.err = err
			close(r.done)
		}
	}
}

func batchBytes(r *request) int {
	n := 0
	for _, rec := range r.recs {
		n += frameSize(len(rec.Key), len(rec.Value))
	}
	return n
}

// commit writes one batch. Any error is fatal for the log: after a failed write
// or fsync the file's state is unknown, and trying again could acknowledge
// data that never reached the disk.
func (l *Log) commit(batch []*request) error {
	if p := l.failed.Load(); p != nil {
		return fmt.Errorf("%w: %v", ErrFailed, *p)
	}
	fail := func(err error) error {
		l.failed.CompareAndSwap(nil, &err)
		return fmt.Errorf("%w: %v", ErrFailed, err)
	}

	total := 0
	for _, r := range batch {
		total += batchBytes(r)
	}
	if l.active.size > 0 && l.active.size+int64(total) > l.opts.SegmentBytes {
		if err := l.roll(); err != nil {
			return fail(err)
		}
	}

	seg := l.active
	ts := l.opts.Now().UnixNano()
	buf := l.scratch[:0]
	var newIdx []indexEntry
	lastIdx := int64(-1)
	seg.imu.RLock()
	if n := len(seg.idx); n > 0 {
		lastIdx = seg.idx[n-1].pos
	}
	seg.imu.RUnlock()

	next := l.nextOffset
	var records int64
	for _, r := range batch {
		r.first = next
		for _, rec := range r.recs {
			pos := seg.size + int64(len(buf))
			if lastIdx < 0 || pos-lastIdx >= int64(l.opts.IndexEveryBytes) {
				newIdx = append(newIdx, indexEntry{next, pos})
				lastIdx = pos
			}
			buf = appendFrame(buf, next, ts, rec.Key, rec.Value)
			next++
			records++
		}
	}
	l.scratch = buf[:0]

	if _, err := seg.f.WriteAt(buf, seg.size); err != nil {
		return fail(fmt.Errorf("write: %w", err))
	}
	if l.opts.Sync == SyncAlways {
		if err := seg.f.Sync(); err != nil {
			return fail(fmt.Errorf("fsync: %w", err))
		}
		l.syncs.Add(1)
	}

	// Durable (or as durable as the policy promises). Let readers see it.
	seg.size += int64(len(buf))
	l.nextOffset = next
	seg.imu.Lock()
	seg.idx = append(seg.idx, newIdx...)
	seg.next = next
	seg.imu.Unlock()
	seg.committed.Store(seg.size)

	l.mu.Lock()
	l.end = next
	wake := l.waiters
	l.waiters = make(chan struct{})
	l.mu.Unlock()
	close(wake)

	l.appends.Add(int64(len(batch)))
	l.records.Add(records)
	l.batches.Add(1)
	l.bytes.Add(int64(len(buf)))
	return nil
}

// roll seals the active segment and starts a new one.
func (l *Log) roll() error {
	old := l.active
	// The old segment must be fully durable before a newer one can exist, so
	// that finding a newer file after a crash proves the older one is intact.
	if err := old.f.Sync(); err != nil {
		return fmt.Errorf("fsync before roll: %w", err)
	}
	l.syncs.Add(1)

	seg, err := l.createSegment(l.nextOffset)
	if err != nil {
		return err
	}
	l.mu.Lock()
	l.segs = append(l.segs, seg)
	l.mu.Unlock()
	l.active = seg
	return l.retain()
}

// retain deletes the oldest segments while the log is over its size limit. It
// never deletes the active one.
//
// Segments are deleted strictly oldest first, and never past one that could not
// be deleted. If a file is held open by something else (a virus scanner on
// Windows, say), Remove fails, the segment stays out of the log's view, and it
// is retried before anything newer is touched. Deleting newer segments anyway
// would leave a gap on disk that reappears at the next Open as a corrupt log.
// A failed directory sync stops the roll before another segment is deleted.
func (l *Log) retain() error {
	limit := l.opts.RetentionBytes
	if limit <= 0 {
		return nil
	}
	for len(l.pendingRemove) > 0 {
		if err := l.fs.Remove(join(l.opts.Dir, l.pendingRemove[0])); err != nil && !isMissing(err) {
			return nil
		}
		l.pendingRemove = l.pendingRemove[1:]
		if err := l.fs.SyncDir(l.opts.Dir); err != nil {
			return fmt.Errorf("sync retention directory: %w", err)
		}
	}
	for {
		l.mu.Lock()
		var total int64
		for _, s := range l.segs {
			total += s.committed.Load()
		}
		if total <= limit || len(l.segs) <= 1 {
			l.mu.Unlock()
			return nil
		}
		old := l.segs[0]
		l.segs = l.segs[1:]
		l.start = l.segs[0].base
		l.mu.Unlock()

		old.life.Lock()
		old.gone = true
		_ = old.f.Close()
		rmErr := l.fs.Remove(join(l.opts.Dir, old.name))
		old.life.Unlock()
		if rmErr != nil && !isMissing(rmErr) {
			l.pendingRemove = append(l.pendingRemove, old.name)
			return nil
		}
		if err := l.fs.SyncDir(l.opts.Dir); err != nil {
			return fmt.Errorf("sync retention directory: %w", err)
		}
	}
}

// syncer fsyncs the active segment on a timer, for SyncInterval.
func (l *Log) syncer() {
	defer l.synWG.Done()
	t := time.NewTicker(l.opts.SyncEvery)
	defer t.Stop()
	for {
		select {
		case <-l.stopSyn:
			return
		case <-t.C:
		}
		l.mu.RLock()
		seg := l.segs[len(l.segs)-1]
		l.mu.RUnlock()
		seg.life.RLock()
		var err error
		if !seg.gone {
			err = seg.f.Sync()
		}
		seg.life.RUnlock()
		if err != nil {
			l.failed.CompareAndSwap(nil, &err)
			return
		}
		l.syncs.Add(1)
	}
}

// Wait blocks until the log has a record at offset or beyond, or ctx ends, or
// the log is closed.
func (l *Log) Wait(ctx context.Context, offset uint64) error {
	for {
		l.mu.RLock()
		end, ch := l.end, l.waiters
		l.mu.RUnlock()
		if end > offset {
			return nil
		}
		l.closeMu.RLock()
		closed := l.closed
		l.closeMu.RUnlock()
		if closed {
			return ErrClosed
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Read returns up to maxRecords records starting at offset, stopping early
// once their frames add up to maxBytes (at least one record is always
// returned if available). Reading at End returns nothing. Records are checked
// as they are read; a corrupt one returns ErrCorrupt rather than bad data.
func (l *Log) Read(offset uint64, maxRecords, maxBytes int) ([]Entry, error) {
	if maxRecords < 1 {
		maxRecords = 1
	}
	if maxBytes < 1 {
		maxBytes = 1
	}
	l.closeMu.RLock()
	closed := l.closed
	l.closeMu.RUnlock()
	if closed {
		// Say so, rather than letting a reader racing shutdown see its segments
		// as "deleted by retention" and conclude it should skip ahead.
		return nil, ErrClosed
	}
	l.mu.RLock()
	segs := append([]*segment(nil), l.segs...)
	start, end := l.start, l.end
	l.mu.RUnlock()

	if offset < start || offset > end {
		return nil, fmt.Errorf("%w: %d is outside [%d, %d]", ErrOffsetOutOfRange, offset, start, end)
	}
	if offset == end {
		return nil, nil
	}

	i := sort.Search(len(segs), func(i int) bool { return segs[i].base > offset }) - 1
	var out []Entry
	bytes := 0
	for ; i < len(segs) && len(out) < maxRecords && bytes < maxBytes; i++ {
		got, n, err := l.readSegment(segs[i], offset, maxRecords-len(out), maxBytes-bytes)
		if err != nil {
			return nil, err
		}
		out = append(out, got...)
		bytes += n
		offset = segs[i].end()
		if offset >= end {
			break
		}
	}
	return out, nil
}

// readSegment returns records from one segment, from offset on.
func (l *Log) readSegment(seg *segment, offset uint64, maxRecords, maxBytes int) ([]Entry, int, error) {
	seg.life.RLock()
	defer seg.life.RUnlock()
	if seg.gone {
		return nil, 0, fmt.Errorf("%w: segment %s was deleted by retention", ErrOffsetOutOfRange, seg.name)
	}
	if err := seg.ensureIndex(l.opts.IndexEveryBytes); err != nil {
		return nil, 0, err
	}

	from := seg.seek(offset)
	limit := seg.committed.Load()
	pos, expect := from.pos, from.offset

	var out []Entry
	used := 0
	window := 64 << 10
	for pos < limit && len(out) < maxRecords && used < maxBytes {
		want := int(min(limit-pos, int64(window)))
		buf := make([]byte, want)
		n, err := seg.f.ReadAt(buf, pos)
		if n < want {
			// The committed region must be fully present in the file.
			return nil, 0, fmt.Errorf("spindle: read %s at byte %d: got %d of %d bytes: %v", seg.name, pos, n, want, err)
		}

		consumed := 0
		for consumed < len(buf) && len(out) < maxRecords && used < maxBytes {
			e, size, derr := decodeFrame(buf[consumed:])
			if errors.Is(derr, errShort) {
				break // the frame continues in the next window
			}
			if derr != nil {
				return nil, 0, fmt.Errorf("%w: segment %s at byte %d: %v", ErrCorrupt, seg.name, pos+int64(consumed), derr)
			}
			if e.Offset != expect {
				return nil, 0, fmt.Errorf("%w: segment %s at byte %d: expected offset %d, found %d",
					ErrCorrupt, seg.name, pos+int64(consumed), expect, e.Offset)
			}
			consumed += size
			expect++
			if e.Offset >= offset {
				out = append(out, e)
				used += size
			}
		}

		switch {
		case consumed > 0:
			pos += int64(consumed)
		case int64(want) >= limit-pos:
			// The window already reaches the end of the committed data and still
			// holds no whole frame.
			return nil, 0, fmt.Errorf("%w: segment %s: incomplete frame at byte %d inside committed data", ErrCorrupt, seg.name, pos)
		default:
			window *= 2 // a frame larger than the window; try again with a bigger one
		}
	}
	return out, used, nil
}

// Close stops accepting appends, finishes the ones queued, fsyncs and closes
// the files.
func (l *Log) Close() error {
	l.closeMu.Lock()
	if l.closed {
		l.closeMu.Unlock()
		return nil
	}
	l.closed = true
	close(l.reqs)
	l.closeMu.Unlock()

	<-l.done
	close(l.stopSyn)
	l.synWG.Wait()

	// Wake anyone in Wait so they can see the log is closed.
	l.mu.Lock()
	close(l.waiters)
	l.waiters = make(chan struct{})
	l.mu.Unlock()

	var err error
	if l.failed.Load() == nil {
		l.mu.RLock()
		active := l.segs[len(l.segs)-1]
		l.mu.RUnlock()
		err = active.f.Sync()
	}
	closeErr := l.closeFiles()
	var unlockErr error
	if l.unlock != nil {
		unlockErr = l.unlock()
	}
	return errors.Join(err, closeErr, unlockErr)
}

func (l *Log) closeFiles() error {
	var errs []error
	for _, s := range l.segs {
		s.life.Lock()
		if !s.gone {
			s.gone = true
			errs = append(errs, s.f.Close())
		}
		s.life.Unlock()
	}
	return errors.Join(errs...)
}
