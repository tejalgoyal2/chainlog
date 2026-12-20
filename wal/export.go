package wal

import (
	"os"

	"github.com/tejalgoyal2/chainlog/raft"
)

// The audit store in package store frames its records the way the log does, so
// that one CRC and one torn-write rule cover both. These are the pieces it
// shares.

// RecordHeaderSize is the number of bytes before a record's payload.
const RecordHeaderSize = headerSize

// ErrRecordShort and ErrRecordChecksum are what ParseRecord returns for a
// record that is cut short and for one that is complete but fails its CRC.
var (
	ErrRecordShort    = errShort
	ErrRecordChecksum = errCRC
)

// AppendRecord appends one framed record of type t to dst.
func AppendRecord(dst []byte, t uint8, payload []byte) []byte {
	return appendRecord(dst, recType(t), payload)
}

// ParseRecord decodes the record at the start of buf and returns its total
// size. On ErrRecordChecksum the size is still returned.
func ParseRecord(buf []byte) (t uint8, payload []byte, size int, err error) {
	rt, payload, size, err := parseRecord(buf)
	return uint8(rt), payload, size, err
}

// EncodeEntry is the payload of an entry record.
func EncodeEntry(e raft.Entry) []byte { return entryPayload(e) }

// DecodeEntry parses the payload of an entry record.
func DecodeEntry(p []byte) (raft.Entry, error) { return decodeEntry(p) }

// SyncFile flushes f to stable storage the way the log does: F_FULLFSYNC on
// macOS, fsync elsewhere.
func SyncFile(f *os.File) error { return syncFile(f) }

// SyncDir flushes a directory, so a created or deleted file is durable.
func SyncDir(dir string) error { return syncDir(dir) }
