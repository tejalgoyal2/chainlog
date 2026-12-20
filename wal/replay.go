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

// replayer rebuilds the state from records in order. ents[i] has index
// base+i+1. The log starts at base: zero for a log that was never compacted,
// the snapshot's index after one, or, when the oldest segments were deleted,
// one below the first entry the oldest remaining segment holds, until the
// snapshot record that made the deletion safe is read.
type replayer struct {
	hs       raft.HardState
	snap     raft.Snapshot
	base     uint64
	ents     []raft.Entry
	anchored bool   // an entry record has been read, so base is fixed
	segMax   uint64 // the highest entry index in the segment being read
}

// last is the index of the last entry replayed.
func (r *replayer) last() uint64 { return r.base + uint64(len(r.ents)) }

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
		if len(r.ents) == 0 && !r.anchored && r.snap.Index == 0 && e.Index >= 1 {
			// Whole segments below a snapshot may have been deleted, so the
			// log can start anywhere. The snapshot record later in the stream
			// says whether that is so: see finish.
			r.base = e.Index - 1
		}
		r.anchored = true
		if want := r.last() + 1; e.Index != want {
			return fmt.Errorf("entry has index %d, the log expects %d", e.Index, want)
		}
		r.ents = append(r.ents, e)
		r.segMax = max(r.segMax, e.Index)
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
		switch {
		case !r.anchored && len(r.ents) == 0:
			// A cut in a segment whose entries sit in deleted segments.
		case keep < r.base || keep > r.last():
			return fmt.Errorf("truncate to %d, but the log holds %d to %d", keep, r.base, r.last())
		default:
			r.ents = r.ents[:keep-r.base]
		}
	case recSnapshot:
		sn, err := decodeSnapshot(payload)
		if err != nil {
			return err
		}
		if sn.Index < r.snap.Index {
			return fmt.Errorf("snapshot at %d after one at %d", sn.Index, r.snap.Index)
		}
		switch {
		case sn.Index <= r.base:
			// Nothing held is covered: the entries below base are gone already.
		case sn.Index <= r.last() && r.ents[sn.Index-r.base-1].Hash == sn.Hash:
			r.ents = r.ents[sn.Index-r.base:]
			r.base = sn.Index
		default:
			// The log does not contain the snapshot's last entry: it is
			// replaced by one that starts after it.
			r.ents, r.base = nil, sn.Index
		}
		r.snap = sn
	default:
		return fmt.Errorf("unknown record type %d", t)
	}
	return nil
}

// finish checks that what was replayed is one log: it must start right after
// the snapshot, or at the beginning when there is none.
func (r *replayer) finish() error {
	if r.base != r.snap.Index {
		return fmt.Errorf("the log starts after index %d but the snapshot is at %d: a segment is missing", r.base, r.snap.Index)
	}
	return nil
}
