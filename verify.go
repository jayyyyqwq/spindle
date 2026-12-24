package spindle

import (
	"errors"
	"fmt"
	"sort"
)

// VerifyReport is the result of Verify.
type VerifyReport struct {
	Segments    int
	Records     uint64
	FirstOffset uint64
	NextOffset  uint64
	// TornTailBytes counts bytes in an incomplete frame at the end of the newest
	// segment. Open would cut them off. Invalid complete frames are problems.
	TornTailBytes int64
	// Problems lists everything that is wrong. Empty means the log is sound.
	Problems []string
}

// OK reports whether Verify found nothing wrong.
func (r VerifyReport) OK() bool { return len(r.Problems) == 0 }

// Verify reads every segment in dir without changing anything and checks every
// checksum, every offset, and that segments join up. It is the full check that
// Open deliberately does not do (Open only scans the newest segment).
func Verify(fsys FS, dir string) (VerifyReport, error) {
	names, err := fsys.List(dir)
	if err != nil {
		return VerifyReport{}, err
	}
	var bases []uint64
	for _, n := range names {
		if base, ok := parseSegmentName(n); ok {
			bases = append(bases, base)
		}
	}
	sort.Slice(bases, func(i, j int) bool { return bases[i] < bases[j] })

	var rep VerifyReport
	rep.Segments = len(bases)
	if len(bases) == 0 {
		return rep, nil
	}
	rep.FirstOffset = bases[0]

	open := func(name string) (File, error) { return fsys.Open(name, false) }
	if reader, ok := fsys.(interface{ OpenReadOnly(string) (File, error) }); ok {
		open = reader.OpenReadOnly
	}
	for i, base := range bases {
		name := segmentName(base)
		f, err := open(join(dir, name))
		if err != nil {
			return rep, err
		}
		size, err := f.Size()
		if err != nil {
			f.Close()
			return rep, err
		}
		end, next, stop, err := scan(f, size, base, nil)
		f.Close()
		if err != nil {
			return rep, fmt.Errorf("read %s: %w", name, err)
		}
		rep.Records += next - base
		rep.NextOffset = next

		last := i == len(bases)-1
		switch {
		case stop == nil:
		case last && errors.Is(stop, errShort):
			rep.TornTailBytes = size - end
		default:
			rep.Problems = append(rep.Problems, fmt.Sprintf("%s: stops at byte %d of %d: %v", name, end, size, stop))
		}
		if !last && next != bases[i+1] {
			rep.Problems = append(rep.Problems, fmt.Sprintf(
				"%s: holds offsets %d to %d but the next segment starts at %d", name, base, next, bases[i+1]))
		}
	}
	return rep, nil
}
