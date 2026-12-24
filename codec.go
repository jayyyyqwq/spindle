package spindle

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
)

// Frame layout, little endian:
//
//	length  uint32   bytes in the payload
//	crc     uint32   CRC-32C of the payload
//	payload:
//	  offset    uint64
//	  timestamp int64    unix nanoseconds
//	  keyLen    uint32
//	  key       keyLen bytes
//	  value     the rest
//
// The offset is inside the checksummed payload, so a frame that was copied or
// duplicated to the wrong place fails the "is this the offset I expected" check
// even though its checksum is fine.
const (
	frameHeader  = 8
	payloadFixed = 8 + 8 + 4

	// MaxRecordBytes is the largest key plus value in one record.
	MaxRecordBytes = 1 << 20
	maxPayload     = payloadFixed + MaxRecordBytes
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Entry is a record as stored: the user's key and value plus the offset and
// timestamp the log gave it.
type Entry struct {
	Offset    uint64
	Timestamp int64 // unix nanoseconds
	Key       []byte
	Value     []byte
}

// frameSize is the number of bytes a record takes on disk.
func frameSize(keyLen, valueLen int) int {
	return frameHeader + payloadFixed + keyLen + valueLen
}

// appendFrame encodes one record and appends it to dst.
func appendFrame(dst []byte, offset uint64, timestamp int64, key, value []byte) []byte {
	start := len(dst)
	payloadLen := payloadFixed + len(key) + len(value)

	dst = binary.LittleEndian.AppendUint32(dst, uint32(payloadLen))
	dst = binary.LittleEndian.AppendUint32(dst, 0) // crc, filled in below
	dst = binary.LittleEndian.AppendUint64(dst, offset)
	dst = binary.LittleEndian.AppendUint64(dst, uint64(timestamp))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(key)))
	dst = append(dst, key...)
	dst = append(dst, value...)

	crc := crc32.Checksum(dst[start+frameHeader:], crcTable)
	binary.LittleEndian.PutUint32(dst[start+4:], crc)
	return dst
}

// decodeFrame reads one frame from the start of b and returns the entry and
// the number of bytes it used. It returns errShort if b ends inside the frame
// and ErrCorrupt if the bytes cannot be a frame. The returned key and value
// are copies.
func decodeFrame(b []byte) (Entry, int, error) {
	if len(b) < frameHeader {
		return Entry{}, 0, errShort
	}
	payloadLen := int(binary.LittleEndian.Uint32(b))
	// Check the length before waiting for that many bytes: a corrupt length
	// must not look like a torn write that is merely incomplete.
	if payloadLen < payloadFixed || payloadLen > maxPayload {
		return Entry{}, 0, fmt.Errorf("%w: frame length %d", ErrCorrupt, payloadLen)
	}
	size := frameHeader + payloadLen
	if len(b) < size {
		return Entry{}, 0, errShort
	}

	payload := b[frameHeader:size]
	if crc32.Checksum(payload, crcTable) != binary.LittleEndian.Uint32(b[4:]) {
		return Entry{}, 0, fmt.Errorf("%w: checksum mismatch", ErrCorrupt)
	}
	keyLen := int(binary.LittleEndian.Uint32(payload[16:]))
	if keyLen > payloadLen-payloadFixed {
		return Entry{}, 0, fmt.Errorf("%w: key length %d", ErrCorrupt, keyLen)
	}

	e := Entry{
		Offset:    binary.LittleEndian.Uint64(payload),
		Timestamp: int64(binary.LittleEndian.Uint64(payload[8:])),
	}
	if keyLen > 0 {
		e.Key = append([]byte(nil), payload[payloadFixed:payloadFixed+keyLen]...)
	}
	if rest := payload[payloadFixed+keyLen:]; len(rest) > 0 {
		e.Value = append([]byte(nil), rest...)
	}
	return e, size, nil
}
