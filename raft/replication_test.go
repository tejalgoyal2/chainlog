package raft

import "testing"

// sendApp delivers an AppendEntries to a follower with the given log and
// returns its reply. entryTerms are the terms of the entries the "leader" ships,
// starting right after prevIndex; the leader's own log is leaderTerms.
func sendApp(t *testing.T, follower *Node, leaderTerms []uint64, prevIndex uint64, shipTo uint64, commit uint64, term uint64) (Message, Ready) {
	t.Helper()
	leader := mkLog(leaderTerms...)
	var prevTerm uint64
	var prevHash Hash
	if prevIndex > 0 {
		prevTerm, prevHash = leader[prevIndex-1].Term, leader[prevIndex-1].Hash
	}
	follower.Step(Message{Type: MsgApp, From: 1, To: follower.id, Term: term,
		PrevLogIndex: prevIndex, PrevLogTerm: prevTerm, PrevHash: prevHash,
		Entries: leader[prevIndex:shipTo], LeaderCommit: commit})
	rd := follower.Ready()
	if len(rd.Messages) != 1 {
		t.Fatalf("want one reply, got %d", len(rd.Messages))
	}
	return rd.Messages[0], rd
}

func termsOf(n *Node) []uint64 {
	var out []uint64
	for _, e := range n.log.ents[1:] {
		out = append(out, e.Term)
	}
	return out
}

func equalTerms(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestFollowerLogConflictHandling(t *testing.T) {
	tests := []struct {
		name         string
		follower     []uint64 // follower's existing log terms
		leader       []uint64 // leader's log terms
		prev         uint64   // prevLogIndex of the AppendEntries
		wantOK       bool
		wantLog      []uint64 // follower log afterwards
		wantPersist  uint64   // Ready.Entries[0].Index, 0 if nothing persisted
		wantConflict [2]uint64
	}{
		{"append to empty log", nil, []uint64{1, 1}, 0, true, []uint64{1, 1}, 1, [2]uint64{}},
		{"idempotent re-delivery changes nothing", []uint64{1, 1, 1}, []uint64{1, 1, 1}, 0, true, []uint64{1, 1, 1}, 0, [2]uint64{}},
		{"old shorter message must not truncate newer entries", []uint64{1, 1, 1, 1}, []uint64{1, 1}, 0, true, []uint64{1, 1, 1, 1}, 0, [2]uint64{}},
		{"conflicting suffix is replaced", []uint64{1, 1, 2, 2}, []uint64{1, 1, 3, 3, 3}, 2, true, []uint64{1, 1, 3, 3, 3}, 3, [2]uint64{}},
		{"conflict in the first entry", []uint64{1, 1}, []uint64{2, 2}, 0, true, []uint64{2, 2}, 1, [2]uint64{}},
		{"extends a matching prefix", []uint64{1, 1}, []uint64{1, 1, 2, 2}, 2, true, []uint64{1, 1, 2, 2}, 3, [2]uint64{}},
		{"log too short: hint is last+1", []uint64{1, 1}, []uint64{1, 1, 1, 1, 1}, 4, false, []uint64{1, 1}, 0, [2]uint64{3, 0}},
		{"term mismatch at prev: hint is start of that term", []uint64{1, 2, 2, 2}, []uint64{1, 1, 3, 3}, 3, false, []uint64{1, 2, 2, 2}, 0, [2]uint64{2, 2}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newTestNode(t, 2, 3, HardState{Term: 1}, tc.follower...)
			reply, rd := sendApp(t, f, tc.leader, tc.prev, uint64(len(tc.leader)), 0, 1)
			if reply.Success != tc.wantOK {
				t.Fatalf("success = %v, want %v", reply.Success, tc.wantOK)
			}
			if !equalTerms(termsOf(f), tc.wantLog) {
				t.Fatalf("log terms = %v, want %v", termsOf(f), tc.wantLog)
			}
			var persistFrom uint64
			if len(rd.Entries) > 0 {
				persistFrom = rd.Entries[0].Index
			}
			if persistFrom != tc.wantPersist {
				t.Fatalf("persist from %d, want %d", persistFrom, tc.wantPersist)
			}
			if !tc.wantOK && [2]uint64{reply.ConflictIndex, reply.ConflictTerm} != tc.wantConflict {
				t.Fatalf("conflict hint = %d/%d, want %v", reply.ConflictIndex, reply.ConflictTerm, tc.wantConflict)
			}
			if tc.wantOK {
				if err := Verify(f.log.ents[1:]); err != nil {
					t.Fatalf("follower chain broken after accept: %v", err)
				}
			}
		})
	}
}

func TestFollowerCommitIsBoundedByVerifiedPrefix(t *testing.T) {
	// The follower holds an unverified tail beyond what this message covers.
	// LeaderCommit=4 must not let it commit entries 3-4, which this message
	// never matched against the leader.
	f := newTestNode(t, 2, 3, HardState{Term: 2}, 1, 1, 1, 1)
	reply, _ := sendApp(t, f, []uint64{1, 1, 2, 2}, 0, 2, 4, 2)
	if !reply.Success || reply.MatchIndex != 2 {
		t.Fatalf("reply = %+v", reply)
	}
	if f.commit != 2 {
		t.Fatalf("commit = %d, want 2 (min(leaderCommit, last new entry))", f.commit)
	}
}

func TestCommitIndexNeverMovesBackward(t *testing.T) {
	f := newTestNode(t, 2, 3, HardState{Term: 1}, 1, 1, 1)
	sendApp(t, f, []uint64{1, 1, 1}, 0, 3, 3, 1)
	sendApp(t, f, []uint64{1, 1, 1}, 0, 1, 1, 1) // delayed older message
	if f.commit != 3 {
		t.Fatalf("commit regressed to %d", f.commit)
	}
}

func TestLeaderBacktracksUsingConflictHint(t *testing.T) {
	// Leader log terms: 1 1 2 2 2 4 4 (last index 7).
	leaderTerms := []uint64{1, 1, 2, 2, 2, 4, 4}
	tests := []struct {
		name     string
		resp     Message
		wantNext uint64
	}{
		{"follower log too short", Message{ConflictIndex: 3}, 3},
		{"leader has the conflicting term: resume after its last entry", Message{ConflictTerm: 2, ConflictIndex: 3}, 6},
		{"leader lacks the conflicting term: resume at follower's term start", Message{ConflictTerm: 3, ConflictIndex: 4}, 4},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			n := newTestNode(t, 1, 3, HardState{Term: 4}, leaderTerms...)
			become(t, n)
			drain(n)
			p := n.peerIndex(2)
			n.next[p] = 8
			m := tc.resp
			m.Type, m.From, m.To, m.Term = MsgAppResp, 2, 1, n.term
			n.Step(m)
			if n.next[p] != tc.wantNext {
				t.Fatalf("nextIndex = %d, want %d", n.next[p], tc.wantNext)
			}
			sent := drain(n)
			if len(sent) != 1 || sent[0].PrevLogIndex != tc.wantNext-1 {
				t.Fatalf("retry = %+v, want prev=%d", sent, tc.wantNext-1)
			}
		})
	}
}

func TestStaleRejectionDoesNotMoveNextIndexForward(t *testing.T) {
	n := newTestNode(t, 1, 3, HardState{Term: 1}, 1, 1, 1, 1)
	become(t, n)
	drain(n)
	p := n.peerIndex(2)
	n.next[p] = 2
	n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: n.term, ConflictIndex: 5})
	if n.next[p] != 2 || len(drain(n)) != 0 {
		t.Fatalf("a stale rejection changed nextIndex to %d", n.next[p])
	}
}

// Entries proposed between two Ready calls go out in one AppendEntries per
// peer, not one per Propose, and a long backlog is cut at MaxEntriesPerMsg.
func TestProposalsBetweenReadiesShareOneAppend(t *testing.T) {
	n := newTestNode(t, 1, 3, HardState{})
	become(t, n)
	n.Ready() // discard the election traffic
	for _, p := range []ID{2, 3} {
		ackFrom(n, p, n.log.lastIndex()) // the no-op is no longer outstanding
	}
	n.Ready()
	n.cfg.MaxEntriesPerMsg = 8

	for i := 0; i < 20; i++ {
		if _, _, err := n.Propose([]byte{byte(i + 1)}); err != nil {
			t.Fatal(err)
		}
	}
	if !n.HasReady() {
		t.Fatal("proposals left nothing to send")
	}
	rd := n.Ready()
	perPeer := map[ID]int{}
	for _, m := range rd.Messages {
		if m.Type != MsgApp {
			t.Fatalf("unexpected %v", m.Type)
		}
		perPeer[m.To]++
		if len(m.Entries) != 8 {
			t.Fatalf("append to %d carries %d entries, want 8 (MaxEntriesPerMsg)", m.To, len(m.Entries))
		}
	}
	if perPeer[2] != 1 || perPeer[3] != 1 {
		t.Fatalf("appends per peer = %v, want exactly one each", perPeer)
	}
	if len(rd.Entries) != 20 {
		t.Fatalf("Ready.Entries = %d, want all 20 proposals to be saved together", len(rd.Entries))
	}
	if n.HasReady() {
		t.Fatal("Ready left work behind")
	}
}
