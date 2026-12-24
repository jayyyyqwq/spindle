package spindle

import (
	"bytes"
	"errors"
	"testing"
)

func TestRecordRoundTrip(t *testing.T) {
	tests := []struct {
		name       string
		key, value []byte
	}{
		{"value only", nil, []byte("hello")},
		{"key and value", []byte("k"), []byte("v")},
		{"empty value", []byte("k"), nil},
		{"both empty", nil, nil},
		{"binary", []byte{0, 255, 1}, []byte{0, 0, 0, 7}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			frame := appendFrame(nil, 42, 1700000000123456789, tc.key, tc.value)
			e, n, err := decodeFrame(frame)
			if err != nil {
				t.Fatal(err)
			}
			if n != len(frame) {
				t.Fatalf("consumed %d of %d bytes", n, len(frame))
			}
			if e.Offset != 42 || e.Timestamp != 1700000000123456789 ||
				!bytes.Equal(e.Key, tc.key) || !bytes.Equal(e.Value, tc.value) {
				t.Fatalf("round trip changed the record: %+v", e)
			}
		})
	}
}

func TestDecodeLeavesFollowingFramesAlone(t *testing.T) {
	buf := appendFrame(nil, 0, 1, nil, []byte("a"))
	first := len(buf)
	buf = appendFrame(buf, 1, 2, nil, []byte("b"))

	e, n, err := decodeFrame(buf)
	if err != nil || n != first || string(e.Value) != "a" {
		t.Fatalf("first frame: %+v n=%d err=%v", e, n, err)
	}
	e, _, err = decodeFrame(buf[n:])
	if err != nil || string(e.Value) != "b" {
		t.Fatalf("second frame: %+v err=%v", e, err)
	}
}

// Every single-bit change anywhere in a frame must be noticed. A frame is
// either intact, or reported as short (a length that now claims more bytes
// than exist) or corrupt. It must never decode to different data.
func TestEveryBitFlipIsDetected(t *testing.T) {
	frame := appendFrame(nil, 7, 99, []byte("key"), []byte("some value"))
	for i := 0; i < len(frame)*8; i++ {
		mutated := append([]byte(nil), frame...)
		mutated[i/8] ^= 1 << (i % 8)

		e, _, err := decodeFrame(mutated)
		if err == nil {
			t.Fatalf("flipping bit %d went unnoticed: %+v", i, e)
		}
	}
}

func TestTruncatedFrameIsShort(t *testing.T) {
	frame := appendFrame(nil, 0, 1, []byte("k"), []byte("value"))
	for n := 0; n < len(frame); n++ {
		_, _, err := decodeFrame(frame[:n])
		if !errors.Is(err, errShort) {
			t.Fatalf("%d of %d bytes: want errShort, got %v", n, len(frame), err)
		}
	}
}

func TestImpossibleLengthsAreCorrupt(t *testing.T) {
	// A length of zero (what an unwritten, zero-filled tail looks like) and a
	// length beyond the maximum must both be rejected without reading further.
	for name, frame := range map[string][]byte{
		"zeros":    make([]byte, 64),
		"too big":  {0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0, 1, 2, 3},
		"too tiny": {1, 0, 0, 0, 0, 0, 0, 0, 9},
	} {
		if _, _, err := decodeFrame(frame); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: want ErrCorrupt, got %v", name, err)
		}
	}
}

func TestFrameSizeMatchesEncoding(t *testing.T) {
	key, value := []byte("abc"), []byte("defgh")
	if got, want := frameSize(len(key), len(value)), len(appendFrame(nil, 0, 0, key, value)); got != want {
		t.Fatalf("frameSize %d, encoded %d", got, want)
	}
}

func FuzzDecodeFrame(f *testing.F) {
	f.Add(appendFrame(nil, 0, 1, nil, []byte("x")))
	f.Add(appendFrame(nil, 5, 1, []byte("k"), []byte("vvvv")))
	f.Add([]byte{})
	f.Add(make([]byte, 40))
	f.Fuzz(func(t *testing.T, data []byte) {
		e, n, err := decodeFrame(data)
		if err != nil {
			return
		}
		// Anything that decodes must re-encode to exactly the bytes consumed.
		again := appendFrame(nil, e.Offset, e.Timestamp, e.Key, e.Value)
		if n > len(data) || !bytes.Equal(again, data[:n]) {
			t.Fatalf("decoded frame does not re-encode to its source bytes")
		}
	})
}
