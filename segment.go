package spindle

import (
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
)

const segmentSuffix = ".log"

// segmentName is the file name for a segment whose first record is base.
// Zero padding keeps directory listings in offset order.
func segmentName(base uint64) string { return fmt.Sprintf("%020d%s", base, segmentSuffix) }

// parseSegmentName returns the base offset encoded in a file name.
func parseSegmentName(name string) (uint64, bool) {
	if len(name) != 20+len(segmentSuffix) || !hasSuffix(name, segmentSuffix) {
		return 0, false
	}
	base, err := strconv.ParseUint(name[:20], 10, 64)
	return base, err == nil
}

// indexEntry says where in the file the record with this offset starts. The
// index is sparse: one entry per IndexEveryBytes of data.
type indexEntry struct {
	offset uint64
	pos    int64
}

// segment is one file of the log.
type segment struct {
	base uint64
	name string
	f    File

	// life guards the file handle. Readers hold it shared while they use the
	// file; retention takes it exclusively to close and delete the file.
	life sync.RWMutex
	gone bool

	// committed is how many bytes of the file readers may see. For the active
	// segment it advances as batches become durable.
	committed atomic.Int64

	// size is the number of bytes written. Only the committer goroutine
	// touches it after Open.
	size int64

	// imu guards the sparse index and next.
	imu   sync.RWMutex
	idx   []indexEntry
	next  uint64 // one past the last record
	built bool   // idx and next are complete (always true for the active segment)
}

func (s *segment) end() uint64 {
	s.imu.RLock()
	defer s.imu.RUnlock()
	return s.next
}

// seek returns the position of the closest indexed record at or before offset.
func (s *segment) seek(offset uint64) indexEntry {
	s.imu.RLock()
	defer s.imu.RUnlock()
	i := sort.Search(len(s.idx), func(i int) bool { return s.idx[i].offset > offset })
	if i == 0 {
		return indexEntry{offset: s.base}
	}
	return s.idx[i-1]
}

// ensureIndex builds the index of a sealed segment the first time it is read,
// by scanning and verifying the whole file. Sealed segments are not scanned at
// Open, so a corrupt one is found here, on first use, or by Verify.
func (s *segment) ensureIndex(every int) error {
	s.imu.RLock()
	built := s.built
	s.imu.RUnlock()
	if built {
		return nil
	}

	s.imu.Lock()
	defer s.imu.Unlock()
	if s.built {
		return nil
	}
	var idx []indexEntry
	var last int64 = -int64(every)
	size := s.committed.Load()
	_, next, stop, err := scan(s.f, size, s.base, func(e Entry, pos int64) {
		if pos-last >= int64(every) {
			idx = append(idx, indexEntry{e.Offset, pos})
			last = pos
		}
	})
	if err != nil {
		return err
	}
	if stop != nil {
		return fmt.Errorf("%w: segment %s: %v", ErrCorrupt, s.name, stop)
	}
	if next != s.next {
		return fmt.Errorf("%w: segment %s holds offsets %d to %d but the next segment starts at %d",
			ErrCorrupt, s.name, s.base, next, s.next)
	}
	s.idx, s.built = idx, true
	return nil
}

// errOffsetMismatch marks a frame that is intact but in the wrong place. That
// is a logic error or a misplaced file, never a torn write, so recovery must
// not quietly cut it off.
var errOffsetMismatch = fmt.Errorf("%w: wrong offset", ErrCorrupt)

// scan reads f from the start, validating every frame, and calls visit for each
// good one with its position. It returns the position just past the last good
// frame, the offset expected next, and why it stopped: nil at a clean end,
// errShort for a torn tail, or a corruption error. err is an I/O failure.
func scan(f File, size int64, base uint64, visit func(e Entry, pos int64)) (end int64, next uint64, stop error, err error) {
	const chunk = 1 << 20
	next = base
	buf := make([]byte, 0, chunk)
	var bufPos, filePos int64
	off := 0

	for {
		if off == len(buf) && filePos >= size {
			return bufPos + int64(off), next, nil, nil
		}
		e, n, derr := decodeFrame(buf[off:])
		switch {
		case derr == nil:
			if e.Offset != next {
				return bufPos + int64(off), next,
					fmt.Errorf("%w: expected offset %d, found %d", errOffsetMismatch, next, e.Offset), nil
			}
			if visit != nil {
				visit(e, bufPos+int64(off))
			}
			off += n
			next++
		case errors.Is(derr, errShort):
			if filePos >= size {
				return bufPos + int64(off), next, errShort, nil
			}
			// Drop what has been consumed, then read more.
			buf = append(buf[:0], buf[off:]...)
			bufPos += int64(off)
			off = 0
			want := int(min(int64(chunk), size-filePos))
			buf = append(buf, make([]byte, want)...)
			read, rerr := f.ReadAt(buf[len(buf)-want:], filePos)
			buf = buf[:len(buf)-want+read]
			filePos += int64(read)
			if rerr != nil && !errors.Is(rerr, io.EOF) {
				return bufPos, next, nil, rerr
			}
			if read == 0 {
				// The file is shorter than its reported size.
				size = filePos
			}
		default:
			return bufPos + int64(off), next, derr, nil
		}
	}
}
