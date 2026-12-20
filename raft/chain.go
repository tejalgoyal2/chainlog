package raft

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
)

// ComputeHash returns SHA-256(prev || term || index || payload), with term and
// index as 8-byte big-endian integers. The fixed-width fields come first and
// the variable-length payload last, so no two inputs encode to the same bytes.
func ComputeHash(prev Hash, term, index uint64, payload []byte) Hash {
	h := sha256.New()
	var buf [16]byte
	binary.BigEndian.PutUint64(buf[0:8], term)
	binary.BigEndian.PutUint64(buf[8:16], index)
	h.Write(prev[:])
	h.Write(buf[:])
	h.Write(payload)
	var out Hash
	h.Sum(out[:0])
	return out
}

// NewEntry builds an entry chained onto prev. The first entry of a log (index
// 1) chains onto the zero Hash.
func NewEntry(prev Hash, term, index uint64, data []byte) Entry {
	return Entry{
		Index:    index,
		Term:     term,
		Data:     data,
		PrevHash: prev,
		Hash:     ComputeHash(prev, term, index, data),
	}
}

// TamperError reports the first entry at which a chain stops verifying.
type TamperError struct {
	// Index is the first index whose record does not verify.
	Index  uint64
	Reason string
}

func (e *TamperError) Error() string {
	return fmt.Sprintf("raft: hash chain broken at index %d: %s", e.Index, e.Reason)
}

// Verify checks a whole log, where log[0] must be index 1 and chain onto the
// zero Hash. It returns nil for a valid log, or the first index that fails.
//
// Editing an entry's payload without recomputing its hash is caught at that
// entry. An attacker who recomputes the edited entry's hash is caught at the
// next entry, whose PrevHash no longer matches, so the reported index is the
// first record that is provably inconsistent. Truncating the tail cannot be
// seen from the log alone; that needs the head hash held somewhere else.
func Verify(log []Entry) *TamperError {
	return VerifyFrom(Hash{}, 1, log)
}

// VerifyFrom checks entries that should start at index first and chain onto
// prev. Followers use it to vet an AppendEntries batch before touching their
// own log.
func VerifyFrom(prev Hash, first uint64, entries []Entry) *TamperError {
	for i := range entries {
		e := &entries[i]
		want := first + uint64(i)
		switch {
		case e.Index != want:
			return &TamperError{Index: want, Reason: fmt.Sprintf("index is %d, want %d", e.Index, want)}
		case e.PrevHash != prev:
			return &TamperError{Index: want, Reason: "prevHash does not match the preceding entry"}
		case e.Hash != ComputeHash(e.PrevHash, e.Term, e.Index, e.Data):
			return &TamperError{Index: want, Reason: "hash does not match term, index and payload"}
		}
		prev = e.Hash
	}
	return nil
}
