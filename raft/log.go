package raft

// raftLog is the node's in-memory log. ents[0] is a sentinel for "index 0":
// term 0 and the zero hash, which every real entry chains from. Real entries
// therefore live at ents[index], and no index arithmetic needs an offset until
// snapshots exist.
//
// unstable tracks the lowest index modified since the host last drained Ready,
// so the host can persist exactly the changed suffix.
type raftLog struct {
	ents     []Entry
	unstable uint64 // 0 means nothing changed
}

// newLog builds a log from persisted entries, which must already be verified.
func newLog(persisted []Entry) *raftLog {
	ents := make([]Entry, 1, len(persisted)+1)
	ents = append(ents, persisted...)
	return &raftLog{ents: ents}
}

func (l *raftLog) lastIndex() uint64 { return uint64(len(l.ents) - 1) }
func (l *raftLog) lastTerm() uint64  { return l.ents[len(l.ents)-1].Term }

// term returns the term at index i; ok is false past the end of the log.
func (l *raftLog) term(i uint64) (uint64, bool) {
	if i > l.lastIndex() {
		return 0, false
	}
	return l.ents[i].Term, true
}

// hash returns the hash of the entry at i (the zero hash for index 0).
func (l *raftLog) hash(i uint64) Hash { return l.ents[i].Hash }

// slice copies entries [lo, hi). Copies keep messages and Ready from aliasing
// the log's backing array, which later truncation would overwrite.
func (l *raftLog) slice(lo, hi uint64) []Entry {
	if lo >= hi {
		return nil
	}
	return append([]Entry(nil), l.ents[lo:hi]...)
}

// appendNew creates and appends a leader-side entry, chaining it to the tail.
func (l *raftLog) appendNew(term uint64, data []byte) Entry {
	idx := l.lastIndex() + 1
	e := NewEntry(l.ents[idx-1].Hash, term, idx, data)
	l.ents = append(l.ents, e)
	l.markChanged(idx)
	return e
}

// truncateAfter drops every entry past index i.
func (l *raftLog) truncateAfter(i uint64) {
	l.ents = l.ents[:i+1]
}

// appendEntries appends already-verified entries at the tail.
func (l *raftLog) appendEntries(es []Entry) {
	if len(es) == 0 {
		return
	}
	l.ents = append(l.ents, es...)
	l.markChanged(es[0].Index)
}

func (l *raftLog) markChanged(i uint64) {
	if l.unstable == 0 || i < l.unstable {
		l.unstable = i
	}
}

// takeUnstable returns the changed suffix and clears the marker.
func (l *raftLog) takeUnstable() []Entry {
	if l.unstable == 0 {
		return nil
	}
	from := l.unstable
	l.unstable = 0
	return l.slice(from, l.lastIndex()+1)
}

// findConflict compares incoming entries with the log. It returns the offset of
// the first entry that is missing or has a different term (the point from which
// the log must be replaced), or -1 if every entry is already present.
//
// fault is true when an entry has the same index and term as ours but a
// different hash. Raft guarantees that cannot happen between honest nodes, so
// it is evidence of tampering and the batch is refused instead of overwriting.
func (l *raftLog) findConflict(es []Entry) (offset int, fault bool) {
	for i := range es {
		t, ok := l.term(es[i].Index)
		if !ok || t != es[i].Term {
			return i, false
		}
		if l.hash(es[i].Index) != es[i].Hash {
			return -1, true
		}
	}
	return -1, false
}

// firstIndexOfTerm returns the lowest index sharing the term of entry i.
func (l *raftLog) firstIndexOfTerm(i uint64) uint64 {
	t := l.ents[i].Term
	for i > 1 && l.ents[i-1].Term == t {
		i--
	}
	return i
}

// lastIndexOfTerm returns the highest index holding term t.
func (l *raftLog) lastIndexOfTerm(t uint64) (uint64, bool) {
	for i := l.lastIndex(); i >= 1; i-- {
		switch {
		case l.ents[i].Term == t:
			return i, true
		case l.ents[i].Term < t:
			return 0, false
		}
	}
	return 0, false
}
