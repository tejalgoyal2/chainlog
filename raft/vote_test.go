package raft

import "testing"

func TestVoteGranting(t *testing.T) {
	// Receiver has log terms [1,1,2] (last index 3, last term 2) and is in term 2.
	tests := []struct {
		name      string
		votedFor  ID
		req       Message
		wantGrant bool
	}{
		{"fresh vote, equal log", 0, Message{Term: 2, LastLogIndex: 3, LastLogTerm: 2}, true},
		{"fresh vote, longer log", 0, Message{Term: 2, LastLogIndex: 5, LastLogTerm: 2}, true},
		{"fresh vote, higher last term but shorter", 0, Message{Term: 2, LastLogIndex: 1, LastLogTerm: 3}, true},
		{"candidate log shorter, same last term", 0, Message{Term: 2, LastLogIndex: 2, LastLogTerm: 2}, false},
		{"candidate last term lower, longer log", 0, Message{Term: 2, LastLogIndex: 9, LastLogTerm: 1}, false},
		{"already voted for another", 3, Message{Term: 2, LastLogIndex: 3, LastLogTerm: 2}, false},
		{"already voted for this candidate", 1, Message{Term: 2, LastLogIndex: 3, LastLogTerm: 2}, true},
		{"stale term", 0, Message{Term: 1, LastLogIndex: 3, LastLogTerm: 2}, false},
		{"higher term clears our vote", 3, Message{Term: 3, LastLogIndex: 3, LastLogTerm: 2}, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			n := newTestNode(t, 2, 3, HardState{Term: 2, VotedFor: tc.votedFor}, 1, 1, 2)
			m := tc.req
			m.Type, m.From, m.To = MsgVote, 1, 2
			n.Step(m)
			rd := n.Ready()
			if len(rd.Messages) != 1 || rd.Messages[0].Type != MsgVoteResp {
				t.Fatalf("want one VoteResp, got %+v", rd.Messages)
			}
			if got := rd.Messages[0].Granted; got != tc.wantGrant {
				t.Fatalf("granted = %v, want %v", got, tc.wantGrant)
			}
			if tc.wantGrant && (rd.HardState == nil && tc.votedFor != 1) {
				t.Fatal("a granted vote must be persisted before the reply is sent")
			}
			if tc.wantGrant && n.hardState().VotedFor != 1 {
				t.Fatalf("votedFor = %d, want 1", n.hardState().VotedFor)
			}
		})
	}
}

func TestVoteIsPersistedWithItsTerm(t *testing.T) {
	n := newTestNode(t, 2, 3, HardState{Term: 1})
	n.Step(Message{Type: MsgVote, From: 3, To: 2, Term: 4})
	rd := n.Ready()
	if rd.HardState == nil || *rd.HardState != (HardState{Term: 4, VotedFor: 3}) {
		t.Fatalf("hard state = %+v, want term 4 vote 3", rd.HardState)
	}
}

func TestElectionNeedsMajority(t *testing.T) {
	n := newTestNode(t, 1, 5, HardState{})
	for i := 0; i < 10; i++ {
		n.Tick()
	}
	if n.state != Candidate || n.term != 1 {
		t.Fatalf("state=%v term=%d, want candidate in term 1", n.state, n.term)
	}
	req := drain(n)
	if len(req) != 4 {
		t.Fatalf("sent %d vote requests, want 4", len(req))
	}
	n.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: 1, Granted: true})
	n.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: 1, Granted: true}) // duplicate must not count twice
	n.Step(Message{Type: MsgVoteResp, From: 3, To: 1, Term: 1, Granted: false})
	if n.state != Candidate {
		t.Fatal("won with 2 of 5 votes")
	}
	n.Step(Message{Type: MsgVoteResp, From: 4, To: 1, Term: 1, Granted: true})
	if n.state != Leader {
		t.Fatal("did not win with 3 of 5 votes")
	}
}

func TestCandidateStepsDownOnHigherTermAndOnLeader(t *testing.T) {
	n := newTestNode(t, 1, 3, HardState{})
	for i := 0; i < 10; i++ {
		n.Tick()
	}
	n.Step(Message{Type: MsgApp, From: 2, To: 1, Term: 1}) // a leader for our own term
	if n.state != Follower || n.leader != 2 {
		t.Fatalf("state=%v leader=%d after AppendEntries from a same-term leader", n.state, n.leader)
	}
	n.Step(Message{Type: MsgVoteResp, From: 3, To: 1, Term: 7})
	if n.term != 7 || n.state != Follower {
		t.Fatalf("term=%d state=%v after seeing a higher term", n.term, n.state)
	}
}
