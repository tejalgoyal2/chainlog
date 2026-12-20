package wal

import (
	"errors"
	"fmt"

	"github.com/tejalgoyal2/chainlog/raft"
)

// CorruptionError reports a record in the middle of the log that cannot be
// trusted. It is not a torn write: more data follows it, or it sits in a
// segment that was closed cleanly.
type CorruptionError struct {
	Segment string // file name, e.g. 0000000000000002.wal
	Offset  int64  // byte offset of the bad record in that file
	Reason  string
}

func (e *CorruptionError) Error() string {
	return fmt.Sprintf("wal: corrupt record in %s at offset %d: %s", e.Segment, e.Offset, e.Reason)
}

// replayer rebuilds the state from records in order.
type replayer struct {
	hs   raft.HardState
	ents []raft.Entry // ents[i] has index i+1
}

// segment applies one segment's records. data is the whole file. last says
// whether it is the final segment, the only one allowed to end in a torn
// record. It returns how many leading bytes are good; if that is less than
// len(data), the rest is a torn tail for the caller to cut off.
func (r *replayer) segment(name string, data []byte, last bool) (good int, err error) {
	off := 0
	for off < len(data) {
		t, payload, size, perr := parseRecord(data[off:])
		switch {
		case perr == nil:
		case last && errors.Is(perr, errShort):
			return off, nil
		case last && errors.Is(perr, errCRC) && off+size == len(data):
			// The final record is complete but wrong. A crash can leave the
			// file's length updated before all of its contents landed.
			return off, nil
		default:
			return 0, &CorruptionError{name, int64(off), perr.Error()}
		}
		if aerr := r.apply(t, payload); aerr != nil {
			return 0, &CorruptionError{name, int64(off), aerr.Error()}
		}
		off += size
	}
	return off, nil
}

func (r *replayer) apply(t recType, payload []byte) error {
	switch t {
	case recEntry:
		e, err := decodeEntry(payload)
		if err != nil {
			return err
		}
		if want := uint64(len(r.ents)) + 1; e.Index != want {
			return fmt.Errorf("entry has index %d, the log expects %d", e.Index, want)
		}
		r.ents = append(r.ents, e)
	case recHardState:
		hs, err := decodeHardState(payload)
		if err != nil {
			return err
		}
		r.hs = hs
	case recTruncate:
		keep, err := decodeTruncate(payload)
		if err != nil {
			return err
		}
		if keep > uint64(len(r.ents)) {
			return fmt.Errorf("truncate to %d, but the log ends at %d", keep, len(r.ents))
		}
		r.ents = r.ents[:keep]
	default:
		return fmt.Errorf("unknown record type %d", t)
	}
	return nil
}
