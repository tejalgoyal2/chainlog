package raft

import "testing"

// ack makes peer p report that it stores everything up to idx.
func ack(n *Node, p ID, idx uint64) {
	n.Step(Message{Type: MsgAppResp, From: p, To: n.id, Term: n.term, Success: true, MatchIndex: idx})
}

func TestCommitRule(t *testing.T) {
	tests := []struct {
		name       string
		cluster    int
		logTerms   []uint64 // leader log before election; leader's term is 3
		acks       map[ID]uint64
		wantCommit uint64
	}{
		{"majority of 3 acks the no-op", 3, []uint64{1, 1}, map[ID]uint64{2: 3}, 3},
		{"no ack, no commit", 3, []uint64{1, 1}, nil, 0},
		{"2 of 5 is not a majority", 5, []uint64{1, 1}, map[ID]uint64{2: 3}, 0},
		{"3 of 5 is a majority", 5, []uint64{1, 1}, map[ID]uint64{2: 3, 3: 3}, 3},
		{"quorum on an old-term entry only: must NOT commit (Figure 8)", 3, []uint64{1, 2}, map[ID]uint64{2: 2}, 0},
		{"old-term entries commit once a current-term entry does", 3, []uint64{1, 2}, map[ID]uint64{2: 3}, 3},
		{"commit is the highest index on a quorum", 5, []uint64{1, 1, 1}, map[ID]uint64{2: 4, 3: 4, 4: 2}, 4},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			n := newTestNode(t, 1, tc.cluster, HardState{Term: 2}, tc.logTerms...)
			become(t, n)
			if n.term != 3 {
				t.Fatalf("leader term = %d, want 3", n.term)
			}
			for p := ID(2); p <= ID(tc.cluster); p++ {
				if idx, ok := tc.acks[p]; ok {
					ack(n, p, idx)
				}
			}
			if n.commit != tc.wantCommit {
				t.Fatalf("commit = %d, want %d", n.commit, tc.wantCommit)
			}
		})
	}
}

func TestLeaderAppendsNoopOnElection(t *testing.T) {
	n := newTestNode(t, 1, 3, HardState{Term: 4}, 1, 4)
	become(t, n)
	last := n.log.ents[n.log.lastIndex()]
	if !last.IsNoop() || last.Term != n.term || last.Index != 3 {
		t.Fatalf("last entry = %+v, want a current-term no-op at index 3", last)
	}
}

func TestProposeOnlyOnLeaderAndNeverEmpty(t *testing.T) {
	n := newTestNode(t, 1, 3, HardState{})
	if _, _, err := n.Propose([]byte("x")); err != ErrNotLeader {
		t.Fatalf("follower Propose err = %v", err)
	}
	become(t, n)
	if _, _, err := n.Propose(nil); err != ErrEmptyCommand {
		t.Fatalf("empty Propose err = %v", err)
	}
	idx, term, err := n.Propose([]byte("x"))
	if err != nil || idx != 2 || term != n.term {
		t.Fatalf("Propose = %d,%d,%v", idx, term, err)
	}
	if err := Verify(n.log.ents[1:]); err != nil {
		t.Fatal(err)
	}
}

func TestReadyDrainsCommittedEntriesOnce(t *testing.T) {
	n := newTestNode(t, 1, 3, HardState{Term: 1})
	become(t, n)
	ack(n, 2, 1)
	rd := n.Ready()
	if len(rd.CommittedEntries) != 1 || rd.CommittedEntries[0].Index != 1 {
		t.Fatalf("committed = %+v", rd.CommittedEntries)
	}
	if again := n.Ready(); len(again.CommittedEntries) != 0 {
		t.Fatal("entries handed out twice")
	}
}

func TestSingleNodeClusterCommitsAlone(t *testing.T) {
	n := newTestNode(t, 1, 1, HardState{})
	for i := 0; i < 10; i++ {
		n.Tick()
	}
	if n.state != Leader {
		t.Fatal("single node did not elect itself")
	}
	idx, _, err := n.Propose([]byte("x"))
	if err != nil || n.commit != idx {
		t.Fatalf("commit = %d, want %d (err %v)", n.commit, idx, err)
	}
}
