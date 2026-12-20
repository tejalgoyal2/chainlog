package raft

import "testing"

// snapNode builds node id of n whose log is the chain of terms, with the first
// snapAt entries compacted into a snapshot (and counted as applied).
func snapNode(t *testing.T, id ID, n int, hs HardState, snapAt int, terms ...uint64) *Node {
	t.Helper()
	full := mkLog(terms...)
	var snap Snapshot
	if snapAt > 0 {
		e := full[snapAt-1]
		snap = Snapshot{Index: e.Index, Term: e.Term, Hash: e.Hash, Meta: []byte("sessions")}
	}
	var peers []ID
	for i := 1; i <= n; i++ {
		peers = append(peers, ID(i))
	}
	node, err := New(Config{ID: id, Peers: peers, ElectionTick: 10, HeartbeatTick: 2, Rand: zeroRand{}},
		Restored{HardState: hs, Snapshot: snap, Entries: full[snapAt:]})
	if err != nil {
		t.Fatal(err)
	}
	return node
}

func TestLogOffsetArithmetic(t *testing.T) {
	full := mkLog(1, 1, 2, 2, 3, 3) // indexes 1..6
	snap := Snapshot{Index: 3, Term: full[2].Term, Hash: full[2].Hash}
	l := newLog(snap, full[3:])

	if l.firstIndex() != 4 || l.lastIndex() != 6 || l.lastTerm() != 3 {
		t.Fatalf("first/last/lastTerm = %d/%d/%d, want 4/6/3", l.firstIndex(), l.lastIndex(), l.lastTerm())
	}
	terms := []struct {
		i    uint64
		term uint64
		ok   bool
	}{
		{1, 0, false}, {2, 0, false}, // compacted away
		{3, 2, true}, // the boundary keeps its term
		{4, 2, true}, {6, 3, true},
		{7, 0, false},
	}
	for _, c := range terms {
		term, ok := l.term(c.i)
		if term != c.term || ok != c.ok {
			t.Errorf("term(%d) = %d,%v want %d,%v", c.i, term, ok, c.term, c.ok)
		}
	}
	if l.hash(3) != full[2].Hash || l.hash(5) != full[4].Hash {
		t.Error("hash at the boundary or above it is wrong")
	}
	if got := l.slice(4, 6); len(got) != 2 || got[0].Index != 4 || got[1].Index != 5 {
		t.Errorf("slice(4,6) = %v", got)
	}
	if got := l.firstIndexOfTerm(6); got != 5 {
		t.Errorf("firstIndexOfTerm(6) = %d, want 5", got)
	}
	// Term 2 starts below the boundary: the answer stops at the first index held.
	if got := l.firstIndexOfTerm(4); got != 4 {
		t.Errorf("firstIndexOfTerm(4) = %d, want 4", got)
	}
	if i, ok := l.lastIndexOfTerm(2); !ok || i != 4 {
		t.Errorf("lastIndexOfTerm(2) = %d,%v want 4,true", i, ok)
	}
	if i, ok := l.lastIndexOfTerm(1); ok {
		t.Errorf("lastIndexOfTerm(1) = %d,true: term 1 is entirely compacted", i)
	}

	l.truncateAfter(4)
	if l.lastIndex() != 4 {
		t.Errorf("after truncateAfter(4) last = %d", l.lastIndex())
	}
	l.truncateAfter(3)
	if l.lastIndex() != 3 || l.lastTerm() != 2 || l.hash(3) != full[2].Hash {
		t.Errorf("truncating to the boundary must leave only the sentinel")
	}
	e := l.appendNew(4, []byte("x"))
	if e.Index != 4 || e.PrevHash != full[2].Hash {
		t.Errorf("appendNew after the boundary = index %d prev %s", e.Index, e.PrevHash.Short())
	}
}

func TestLogCompactMovesTheSentinel(t *testing.T) {
	full := mkLog(1, 1, 2, 2, 3)
	l := newLog(Snapshot{}, full)
	l.compact(2)
	if l.offset != 2 || l.firstIndex() != 3 || l.lastIndex() != 5 {
		t.Fatalf("offset/first/last = %d/%d/%d", l.offset, l.firstIndex(), l.lastIndex())
	}
	if l.hash(2) != full[1].Hash || l.hash(5) != full[4].Hash {
		t.Error("hashes changed across compaction")
	}
	l.compact(5)
	if l.lastIndex() != 5 || len(l.ents) != 1 || l.lastTerm() != 3 {
		t.Errorf("compacting everything must leave the sentinel for the last entry")
	}
	l.reset(Snapshot{Index: 9, Term: 4, Hash: Hash{1}})
	if l.firstIndex() != 10 || l.lastIndex() != 9 || l.lastTerm() != 4 || l.unstable != 0 {
		t.Errorf("reset: first/last/term = %d/%d/%d", l.firstIndex(), l.lastIndex(), l.lastTerm())
	}
}

func TestCompact(t *testing.T) {
	tests := []struct {
		name    string
		index   uint64
		wantErr bool
		wantOff uint64
	}{
		{"to the applied index", 4, false, 4},
		{"below the applied index", 2, false, 2},
		{"past the applied index", 5, true, 0},
		{"index zero", 0, true, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			n := newTestNode(t, 2, 3, HardState{Term: 1}, 1, 1, 1, 1, 1)
			sendApp(t, n, []uint64{1, 1, 1, 1, 1}, 0, 5, 4, 1) // commits and applies 4
			err := n.Compact(tc.index, []byte("meta"))
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
			if tc.wantErr {
				return
			}
			st := n.Status()
			if st.SnapshotIndex != tc.wantOff || st.FirstIndex != tc.wantOff+1 || st.LastIndex != 5 {
				t.Errorf("status = %+v", st)
			}
			if n.snap.Index != tc.index || string(n.snap.Meta) != "meta" || n.snap.Hash != mkLog(1, 1, 1, 1, 1)[tc.index-1].Hash {
				t.Errorf("snapshot = %+v", n.snap)
			}
			if err := n.Compact(tc.index, nil); err != ErrCompacted {
				t.Errorf("compacting to the same index again: err = %v, want ErrCompacted", err)
			}
		})
	}
}

func TestRestoredWithSnapshot(t *testing.T) {
	n := snapNode(t, 1, 3, HardState{Term: 2}, 3, 1, 1, 2, 2, 2)
	st := n.Status()
	if st.FirstIndex != 4 || st.LastIndex != 5 || st.Commit != 3 || st.Applied != 3 {
		t.Fatalf("status = %+v", st)
	}
	n.Step(Message{Type: MsgApp, From: 2, To: 1, Term: 2, PrevLogIndex: 5, PrevLogTerm: 2, PrevHash: mkLog(1, 1, 2, 2, 2)[4].Hash, LeaderCommit: 5})
	rd := n.Ready()
	if len(rd.CommittedEntries) != 2 || rd.CommittedEntries[0].Index != 4 {
		t.Fatalf("committed %v: a restart must deliver only what follows the snapshot", rd.CommittedEntries)
	}

	// A host whose store is ahead of the snapshot says so with Applied.
	full := mkLog(1, 1, 2, 2, 2)
	snap := Snapshot{Index: 3, Term: 2, Hash: full[2].Hash}
	m, err := New(Config{ID: 1, Peers: []ID{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 2, Rand: zeroRand{}},
		Restored{Snapshot: snap, Entries: full[3:], Applied: 4})
	if err != nil {
		t.Fatal(err)
	}
	if st := m.Status(); st.Applied != 4 || st.Commit != 4 {
		t.Errorf("applied/commit = %d/%d, want 4/4", st.Applied, st.Commit)
	}
	for _, bad := range []uint64{2, 6} {
		if _, err := New(Config{ID: 1, Peers: []ID{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 2, Rand: zeroRand{}},
			Restored{Snapshot: snap, Entries: full[3:], Applied: bad}); err == nil {
			t.Errorf("Applied %d outside the log was accepted", bad)
		}
	}
	// Entries that do not chain from the snapshot are refused.
	if _, err := New(Config{ID: 1, Peers: []ID{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 2, Rand: zeroRand{}},
		Restored{Snapshot: Snapshot{Index: 3, Term: 2, Hash: Hash{9}}, Entries: full[3:]}); err == nil {
		t.Error("a log that does not chain from the snapshot hash was accepted")
	}
}

func TestFollowerConflictHintsAcrossTheBoundary(t *testing.T) {
	// The follower compacted through index 4. Terms: 1 1 2 2 | 2 3.
	leaderTerms := []uint64{1, 1, 2, 2, 3, 3, 3}
	full := mkLog(leaderTerms...)
	tests := []struct {
		name         string
		prev         uint64
		prevTerm     uint64
		ship         uint64
		wantOK       bool
		wantMatch    uint64
		wantConflict [2]uint64
	}{
		{"prev at the boundary matches through the sentinel", 4, 2, 7, true, 7, [2]uint64{}},
		{"prev below the boundary: the shared entries are skipped", 2, 1, 7, true, 7, [2]uint64{}},
		{"prev below the boundary and nothing past it", 2, 1, 4, true, 4, [2]uint64{}},
		{"prev past the log: hint is last+1", 7, 3, 7, false, 0, [2]uint64{7, 0}},
		{"term mismatch above the boundary: hint is the term's start", 5, 3, 7, false, 0, [2]uint64{5, 2}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := snapNode(t, 2, 3, HardState{Term: 1}, 4, 1, 1, 2, 2, 2, 2)
			var prevHash Hash
			if tc.prev > 0 {
				prevHash = full[tc.prev-1].Hash
			}
			f.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 1,
				PrevLogIndex: tc.prev, PrevLogTerm: tc.prevTerm, PrevHash: prevHash, Entries: full[tc.prev:tc.ship]})
			rd := f.Ready()
			if len(rd.Messages) != 1 {
				t.Fatalf("want one reply, got %d", len(rd.Messages))
			}
			r := rd.Messages[0]
			if r.Success != tc.wantOK || r.MatchIndex != tc.wantMatch || r.ChainFault {
				t.Fatalf("reply ok=%v match=%d fault=%v, want ok=%v match=%d", r.Success, r.MatchIndex, r.ChainFault, tc.wantOK, tc.wantMatch)
			}
			if !tc.wantOK && [2]uint64{r.ConflictIndex, r.ConflictTerm} != tc.wantConflict {
				t.Errorf("conflict = %d/%d, want %v", r.ConflictIndex, r.ConflictTerm, tc.wantConflict)
			}
		})
	}

	t.Run("a conflict in the term that crosses the boundary stops at the first index held", func(t *testing.T) {
		// Term 2 spans indexes 3..6; the follower holds 5 and 6 of it.
		f := snapNode(t, 2, 3, HardState{Term: 1}, 4, 1, 1, 2, 2, 2, 2)
		f.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 1, PrevLogIndex: 6, PrevLogTerm: 3, PrevHash: full[5].Hash})
		r := f.Ready().Messages[0]
		if r.Success || r.ConflictTerm != 2 || r.ConflictIndex != 5 {
			t.Fatalf("reply = %+v, want conflict 5/2", r)
		}
	})

	t.Run("an entry at the boundary with another hash is refused", func(t *testing.T) {
		f := snapNode(t, 2, 3, HardState{Term: 1}, 4, 1, 1, 2, 2, 2, 2)
		forged := append([]Entry(nil), full[2:5]...)
		forged[1].Hash = Hash{7} // index 4
		f.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 1, PrevLogIndex: 2, PrevLogTerm: 1, PrevHash: full[1].Hash, Entries: forged})
		r := f.Ready().Messages[0]
		if r.Success || !r.ChainFault || f.Status().ChainRejects != 1 {
			t.Fatalf("reply = %+v", r)
		}
	})
}

// leaderWithSnapshot returns a leader of term 2 whose log is compacted through
// index 4 of 6, with its outbox drained.
func leaderWithSnapshot(t *testing.T) *Node {
	t.Helper()
	n := snapNode(t, 1, 3, HardState{Term: 1}, 4, 1, 1, 1, 1, 1, 1)
	become(t, n)
	n.Ready()
	return n
}

func TestLeaderSendsSnapshotBelowFirstIndex(t *testing.T) {
	appResp := func(from ID, ok bool, match, conflict uint64) Message {
		return Message{Type: MsgAppResp, From: from, To: 1, Term: 2, Success: ok, MatchIndex: match, ConflictIndex: conflict}
	}
	tests := []struct {
		name     string
		replies  []Message
		wantType MsgType
		wantPrev uint64 // for MsgApp
	}{
		{"peer needs entries it can still get", []Message{appResp(2, false, 0, 5)}, MsgApp, 4},
		{"peer rejects with a hint below the boundary", []Message{appResp(2, false, 0, 1)}, MsgSnap, 0},
		{"peer needs the boundary entry itself", []Message{appResp(2, false, 0, 4)}, MsgSnap, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			n := leaderWithSnapshot(t)
			for _, r := range tc.replies {
				n.Step(r)
			}
			var got []Message
			for _, m := range drain(n) {
				if m.To == 2 {
					got = append(got, m)
				}
			}
			if len(got) != 1 || got[0].Type != tc.wantType {
				t.Fatalf("messages to 2 = %v, want one %v", got, tc.wantType)
			}
			switch m := got[0]; m.Type {
			case MsgApp:
				if m.PrevLogIndex != tc.wantPrev || m.PrevHash != mkLog(1, 1, 1, 1)[3].Hash {
					t.Errorf("prev = %d/%s, want %d with the boundary's hash", m.PrevLogIndex, m.PrevHash.Short(), tc.wantPrev)
				}
			case MsgSnap:
				if m.Snap.Index != 4 || m.Snap.Term != 1 || string(m.Snap.Meta) != "sessions" || m.Snap.Hash != mkLog(1, 1, 1, 1)[3].Hash {
					t.Errorf("snapshot = %+v", m.Snap)
				}
			}
		})
	}

	t.Run("an acknowledged snapshot resumes entries after it", func(t *testing.T) {
		n := leaderWithSnapshot(t)
		n.Step(appResp(2, false, 0, 1))
		if ms := drain(n); !hasType(ms, MsgSnap, 2) {
			t.Fatalf("no snapshot sent: %v", ms)
		}
		n.Step(appResp(2, true, 4, 0))
		var app *Message
		for _, m := range drain(n) {
			if m.To == 2 && m.Type == MsgApp {
				app = &m
			}
		}
		if app == nil || app.PrevLogIndex != 4 || len(app.Entries) != 3 || app.Entries[0].Index != 5 {
			t.Fatalf("after the snapshot the leader sent %+v", app)
		}
	})

	t.Run("every heartbeat repeats the snapshot until it is answered", func(t *testing.T) {
		n := leaderWithSnapshot(t)
		n.Step(appResp(2, false, 0, 1))
		drain(n)
		for i := 0; i < 4; i++ {
			n.Tick()
		}
		if ms := drain(n); !hasType(ms, MsgSnap, 2) {
			t.Fatalf("heartbeat to a peer below the boundary was %v", ms)
		}
	})

	t.Run("a leader that compacts past a lagging peer sends it the snapshot from then on", func(t *testing.T) {
		n := snapNode(t, 1, 3, HardState{Term: 1}, 0, 1, 1, 1, 1, 1, 1)
		become(t, n)
		n.Step(Message{Type: MsgAppResp, From: 3, To: 1, Term: 2, Success: true, MatchIndex: 7})
		n.Step(appResp(2, false, 0, 1))
		if ms := drain(n); hasType(ms, MsgSnap, 2) {
			t.Fatal("nothing is compacted yet, so entries must be sent")
		}
		if n.Status().Applied < 7 {
			t.Fatalf("applied = %d, want the no-op committed", n.Status().Applied)
		}
		if err := n.Compact(n.Status().Applied, []byte("m")); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 2; i++ {
			n.Tick()
		}
		if ms := drain(n); !hasType(ms, MsgSnap, 2) {
			t.Fatalf("after compaction the lagging peer got %v", ms)
		}
	})
}

func hasType(ms []Message, t MsgType, to ID) bool {
	for _, m := range ms {
		if m.Type == t && m.To == to {
			return true
		}
	}
	return false
}

func snapMsg(full []Entry, at int, term uint64) Message {
	e := full[at-1]
	return Message{Type: MsgSnap, From: 1, To: 2, Term: term,
		Snap: Snapshot{Index: e.Index, Term: e.Term, Hash: e.Hash, Meta: []byte("sessions")}}
}

func TestFollowerHandlesSnapshots(t *testing.T) {
	full := mkLog(1, 1, 1, 2, 2, 2, 2, 2)

	t.Run("a snapshot ahead of an empty log is installed", func(t *testing.T) {
		f := newTestNode(t, 2, 3, HardState{Term: 1})
		f.Step(snapMsg(full, 5, 2))
		rd := f.Ready()
		if rd.Snapshot == nil || rd.Snapshot.Index != 5 || rd.Snapshot.Term != 2 || string(rd.Snapshot.Meta) != "sessions" {
			t.Fatalf("Ready.Snapshot = %+v", rd.Snapshot)
		}
		r := rd.Messages[0]
		if !r.Success || r.MatchIndex != 5 {
			t.Fatalf("reply = %+v", r)
		}
		st := f.Status()
		if st.FirstIndex != 6 || st.LastIndex != 5 || st.Commit != 5 || st.Applied != 5 || st.Term != 2 {
			t.Fatalf("status = %+v", st)
		}
		if len(rd.CommittedEntries) != 0 || len(rd.Entries) != 0 {
			t.Errorf("a snapshot is applied by the host, not delivered as entries: %v %v", rd.CommittedEntries, rd.Entries)
		}
		// Entries then continue from the snapshot.
		f.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 2, PrevLogIndex: 5, PrevLogTerm: 2, PrevHash: full[4].Hash, Entries: full[5:7], LeaderCommit: 7})
		rd = f.Ready()
		if !rd.Messages[0].Success || len(rd.Entries) != 2 || rd.Entries[0].Index != 6 || len(rd.CommittedEntries) != 2 {
			t.Fatalf("entries after the snapshot: %+v", rd)
		}
		if f.Ready().Snapshot != nil {
			t.Error("the snapshot was reported twice")
		}
	})

	t.Run("a log that conflicts with the snapshot is replaced", func(t *testing.T) {
		f := newTestNode(t, 2, 3, HardState{Term: 1}, 1, 1, 3, 3, 3, 3, 3)
		f.Step(snapMsg(full, 5, 2))
		rd := f.Ready()
		if rd.Snapshot == nil || f.Status().LastIndex != 5 || len(rd.Entries) != 0 {
			t.Fatalf("snapshot %+v last %d entries %d", rd.Snapshot, f.Status().LastIndex, len(rd.Entries))
		}
	})

	t.Run("a stale snapshot changes nothing and reports how far the node is", func(t *testing.T) {
		f := snapNode(t, 2, 3, HardState{Term: 2}, 6, 1, 1, 1, 2, 2, 2, 2, 2)
		before := f.Status()
		f.Step(snapMsg(full, 5, 2))
		rd := f.Ready()
		if rd.Snapshot != nil {
			t.Fatal("a stale snapshot was installed")
		}
		r := rd.Messages[0]
		if !r.Success || r.MatchIndex != 6 {
			t.Fatalf("reply = %+v, want success at the commit index 6", r)
		}
		after := f.Status()
		before.Leader = after.Leader // the sender is a leader the node now knows
		if after != before {
			t.Errorf("status changed: %+v -> %+v", before, after)
		}
	})

	t.Run("a snapshot for entries already in the log moves the commit and keeps the log", func(t *testing.T) {
		f := newTestNode(t, 2, 3, HardState{Term: 2}, 1, 1, 1, 2, 2, 2, 2)
		f.Step(snapMsg(full, 5, 2))
		rd := f.Ready()
		if rd.Snapshot != nil {
			t.Fatal("the log held the snapshot's entry, so nothing needed installing")
		}
		st := f.Status()
		if st.Commit != 5 || st.LastIndex != 7 || st.FirstIndex != 1 {
			t.Fatalf("status = %+v", st)
		}
		if r := rd.Messages[0]; !r.Success || r.MatchIndex != 5 {
			t.Fatalf("reply = %+v", r)
		}
		if len(rd.CommittedEntries) != 5 {
			t.Errorf("committed %d entries, want 1..5 delivered from the log", len(rd.CommittedEntries))
		}
	})

	t.Run("the snapshot's entry with another hash is a chain fault", func(t *testing.T) {
		f := newTestNode(t, 2, 3, HardState{Term: 2}, 1, 1, 1, 2, 2, 2, 2)
		m := snapMsg(full, 5, 2)
		m.Snap.Hash = Hash{9}
		f.Step(m)
		rd := f.Ready()
		if rd.Snapshot != nil || !rd.Messages[0].ChainFault || rd.Messages[0].Success || f.Status().Commit != 0 {
			t.Fatalf("ready = %+v", rd)
		}
	})

	t.Run("a snapshot from an old term is answered with ours and ignored", func(t *testing.T) {
		f := newTestNode(t, 2, 3, HardState{Term: 5})
		f.Step(snapMsg(full, 5, 3))
		rd := f.Ready()
		if rd.Snapshot != nil || rd.Messages[0].Term != 5 || rd.Messages[0].Success {
			t.Fatalf("ready = %+v", rd)
		}
	})

	t.Run("a snapshot of a newer term moves the term", func(t *testing.T) {
		f := newTestNode(t, 2, 3, HardState{Term: 1})
		f.Step(snapMsg(full, 5, 4))
		if st := f.Status(); st.Term != 4 || st.Leader != 1 {
			t.Fatalf("status = %+v", st)
		}
	})

	t.Run("a leader ignores a snapshot of its own term", func(t *testing.T) {
		n := newTestNode(t, 2, 3, HardState{Term: 1})
		become(t, n)
		n.Ready()
		n.Step(Message{Type: MsgSnap, From: 1, To: 2, Term: n.term, Snap: Snapshot{Index: 5}})
		if rd := n.Ready(); rd.Snapshot != nil || len(rd.Messages) != 0 {
			t.Fatalf("ready = %+v", rd)
		}
	})
}
