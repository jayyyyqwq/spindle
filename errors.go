package spindle

import "errors"

var (
	// ErrCorrupt means stored bytes failed a check: a bad checksum, an
	// impossible length, or an offset that is not the one expected.
	ErrCorrupt = errors.New("spindle: corrupt data")
	// ErrClosed means the log has been closed.
	ErrClosed = errors.New("spindle: log is closed")
	// ErrFailed means an earlier write or sync failed. After a failed fsync the
	// state of the file is unknowable, so the log refuses all further appends.
	// Reopen it to recover.
	ErrFailed = errors.New("spindle: log failed, reopen it")
	// ErrOffsetOutOfRange means the offset is before the oldest retained
	// record or after the end of the log.
	ErrOffsetOutOfRange = errors.New("spindle: offset out of range")
	// ErrLocked means another log (in this or another process) already has the
	// directory open.
	ErrLocked = errors.New("spindle: directory is in use by another log")
	// ErrRecordTooLarge means a record's key and value together exceed
	// MaxRecordBytes.
	ErrRecordTooLarge = errors.New("spindle: record too large")

	// errShort means the buffer ends before the frame does. At the tail of a
	// file that is a torn write, not corruption.
	errShort = errors.New("spindle: incomplete frame")
)
