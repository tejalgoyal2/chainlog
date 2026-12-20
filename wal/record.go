package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"

	"github.com/tejalgoyal2/chainlog/raft"
)

type recType uint8

const (
	recEntry recType = iota + 1
	recHardState
	recTruncate
	recSnapshot
)

const (
	headerSize     = 9               // length + crc + type
	entryFixedSize = 8 + 8 + 32 + 32 // index, term, prevHash, hash
	maxPayload     = 1 << 28         // a length beyond this is never a real record
	hardStateSize  = 16
	truncateSize   = 8
	snapshotFixed  = 8 + 8 + 32 // index, term, hash, then the meta
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// checksum covers the length field, the type and the payload.
func checksum(length []byte, t recType, payload []byte) uint32 {
	c := crc32.Update(0, castagnoli, length)
	c = crc32.Update(c, castagnoli, []byte{byte(t)})
	return crc32.Update(c, castagnoli, payload)
}

// appendRecord appends one encoded record to dst.
func appendRecord(dst []byte, t recType, payload []byte) []byte {
	var h [headerSize]byte
	binary.LittleEndian.PutUint32(h[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(h[4:8], checksum(h[0:4], t, payload))
	h[8] = byte(t)
	dst = append(dst, h[:]...)
	return append(dst, payload...)
}

func entryPayload(e raft.Entry) []byte {
	p := make([]byte, entryFixedSize, entryFixedSize+len(e.Data))
	binary.LittleEndian.PutUint64(p[0:], e.Index)
	binary.LittleEndian.PutUint64(p[8:], e.Term)
	copy(p[16:48], e.PrevHash[:])
	copy(p[48:80], e.Hash[:])
	return append(p, e.Data...)
}

func decodeEntry(p []byte) (raft.Entry, error) {
	if len(p) < entryFixedSize {
		return raft.Entry{}, fmt.Errorf("entry record is %d bytes, want at least %d", len(p), entryFixedSize)
	}
	e := raft.Entry{
		Index: binary.LittleEndian.Uint64(p[0:]),
		Term:  binary.LittleEndian.Uint64(p[8:]),
	}
	copy(e.PrevHash[:], p[16:48])
	copy(e.Hash[:], p[48:80])
	if n := len(p) - entryFixedSize; n > 0 {
		e.Data = append([]byte(nil), p[entryFixedSize:]...)
	}
	return e, nil
}

func hardStatePayload(hs raft.HardState) []byte {
	p := make([]byte, hardStateSize)
	binary.LittleEndian.PutUint64(p[0:], hs.Term)
	binary.LittleEndian.PutUint64(p[8:], uint64(hs.VotedFor))
	return p
}

func decodeHardState(p []byte) (raft.HardState, error) {
	if len(p) != hardStateSize {
		return raft.HardState{}, fmt.Errorf("hard-state record is %d bytes, want %d", len(p), hardStateSize)
	}
	return raft.HardState{
		Term:     binary.LittleEndian.Uint64(p[0:]),
		VotedFor: raft.ID(binary.LittleEndian.Uint64(p[8:])),
	}, nil
}

func truncatePayload(keep uint64) []byte {
	p := make([]byte, truncateSize)
	binary.LittleEndian.PutUint64(p, keep)
	return p
}

func decodeTruncate(p []byte) (uint64, error) {
	if len(p) != truncateSize {
		return 0, fmt.Errorf("truncate record is %d bytes, want %d", len(p), truncateSize)
	}
	return binary.LittleEndian.Uint64(p), nil
}

func snapshotPayload(s raft.Snapshot) []byte {
	p := make([]byte, snapshotFixed, snapshotFixed+len(s.Meta))
	binary.LittleEndian.PutUint64(p[0:], s.Index)
	binary.LittleEndian.PutUint64(p[8:], s.Term)
	copy(p[16:48], s.Hash[:])
	return append(p, s.Meta...)
}

func decodeSnapshot(p []byte) (raft.Snapshot, error) {
	if len(p) < snapshotFixed {
		return raft.Snapshot{}, fmt.Errorf("snapshot record is %d bytes, want at least %d", len(p), snapshotFixed)
	}
	s := raft.Snapshot{Index: binary.LittleEndian.Uint64(p[0:]), Term: binary.LittleEndian.Uint64(p[8:])}
	copy(s.Hash[:], p[16:48])
	if n := len(p) - snapshotFixed; n > 0 {
		s.Meta = append([]byte(nil), p[snapshotFixed:]...)
	}
	return s, nil
}

var (
	// errShort means the buffer ends before the record does.
	errShort = errors.New("record cut short")
	// errCRC means the record is complete but its checksum is wrong.
	errCRC = errors.New("checksum mismatch")
)

// parseRecord decodes the record at the start of buf and returns its total
// size. On errCRC the size is still returned, so the caller can tell whether
// the bad record is the last thing in the file.
func parseRecord(buf []byte) (t recType, payload []byte, size int, err error) {
	if len(buf) < headerSize {
		return 0, nil, 0, errShort
	}
	n := binary.LittleEndian.Uint32(buf[0:4])
	if n > maxPayload {
		// No writer produces this, so the length field is damaged. Report it
		// as cut short: the record claims to run past any plausible end.
		return 0, nil, 0, errShort
	}
	size = headerSize + int(n)
	if len(buf) < size {
		return 0, nil, 0, errShort
	}
	t = recType(buf[8])
	payload = buf[headerSize:size]
	if binary.LittleEndian.Uint32(buf[4:8]) != checksum(buf[0:4], t, payload) {
		return 0, nil, size, errCRC
	}
	return t, payload, size, nil
}
