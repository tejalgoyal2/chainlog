package raft

import "testing"

// flowLeader returns node 1 of 3 as leader of term 2 with the given entries from
// term 1 and both followers known to hold everything, so that nothing is
// outstanding.
func flowLeader(t *testing.T, terms ...uint64) *Node {
	t.Helper()
	n := newTestNode(t, 1, 3, HardState{Term: 1}, terms...)
	become(t, n)
	drain(n)
	ackFrom(n, 2, n.log.lastIndex())
	ackFrom(n, 3, n.log.lastIndex())
	drain(n)
	return n
}

// ackFrom steps in a follower's success answer up to match.
func ackFrom(n *Node, from ID, match uint64) {
	n.Step(Message{Type: MsgAppResp, From: from, To: n.id, Term: n.term, Success: true, MatchIndex: match})
}

func propose(t *testing.T, n *Node, k int) {
	t.Helper()
	for i := 0; i < k; i++ {
		if _, _, err := n.Propose([]byte{byte(i + 1)}); err != nil {
			t.Fatal(err)
		}
	}
}

// to returns the messages addressed to id.
func to(msgs []Message, id ID) []Message {
	var out []Message
	for _, m := range msgs {
		if m.To == id {
			out = append(out, m)
		}
	}
	return out
}

func tick(n *Node, k int) []Message {
	var out []Message
	for i := 0; i < k; i++ {
		n.Tick()
		out = append(out, drain(n)...)
	}
	return out
}

// shape is what the flow control tests look at in a message.
type shape struct {
	prev, entries uint64
}

func shapes(msgs []Message) []shape {
	var out []shape
	for _, m := range msgs {
		out = append(out, shape{m.PrevLogIndex, uint64(len(m.Entries))})
	}
	return out
}

// Each case starts with a leader whose log ends at index 4 (entries 1-3 from
// term 1 and its no-op), followers up to date, and then proposes two entries, so
// that entries 5-6 are outstanding to both.
func TestLeaderKeepsOneBatchOutstanding(t *testing.T) {
	const resend = resendHeartbeats * 2 // HeartbeatTick is 2 in newTestNode
	tests := []struct {
		name string
		do   func(t *testing.T, n *Node) []Message
		want []shape // what goes to node 2
	}{
		{"a heartbeat carries no entries and sits at the match index",
			func(t *testing.T, n *Node) []Message { return tick(n, 2) },
			[]shape{{4, 0}}},
		{"the answer to a heartbeat sends nothing",
			func(t *testing.T, n *Node) []Message {
				tick(n, 2)
				ackFrom(n, 2, 4)
				return drain(n)
			}, nil},
		{"a proposal waits for the outstanding batch",
			func(t *testing.T, n *Node) []Message {
				propose(t, n, 3)
				return drain(n)
			}, nil},
		{"the answer sends what was proposed meanwhile in one batch",
			func(t *testing.T, n *Node) []Message {
				propose(t, n, 3)
				drain(n)
				ackFrom(n, 2, 6)
				return drain(n)
			}, []shape{{6, 3}}},
		{"an answer that falls short of the batch releases nothing",
			func(t *testing.T, n *Node) []Message {
				propose(t, n, 1)
				ackFrom(n, 2, 5)
				return drain(n)
			}, nil},
		{"the second copy of an answer sends nothing",
			func(t *testing.T, n *Node) []Message {
				propose(t, n, 3)
				ackFrom(n, 2, 6)
				drain(n)
				ackFrom(n, 2, 6)
				return drain(n)
			}, nil},
		{"a lost batch is not resent before the timeout",
			func(t *testing.T, n *Node) []Message { return tick(n, resend-1) },
			[]shape{{4, 0}}},
		{"a lost batch is resent at the first heartbeat after the timeout",
			func(t *testing.T, n *Node) []Message {
				tick(n, resend-1)
				return tick(n, 1)
			}, []shape{{4, 2}}},
		{"a rejection backs up and resends at once",
			func(t *testing.T, n *Node) []Message {
				n.match[n.peerIndex(2)] = 0 // a new leader has not learnt it yet
				n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: n.term, ConflictIndex: 2})
				return drain(n)
			}, []shape{{1, 5}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			n := flowLeader(t, 1, 1, 1)
			propose(t, n, 2)
			if got := shapes(to(drain(n), 2)); len(got) != 1 || got[0] != (shape{4, 2}) {
				t.Fatalf("the proposals went out as %v, want entries 5-6", got)
			}
			got := shapes(to(tc.do(t, n), 2))
			if len(got) != len(tc.want) {
				t.Fatalf("sent %v, want %v", got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Fatalf("sent %v, want %v", got, tc.want)
				}
			}
		})
	}
}

// What one term left outstanding must not hold back the next.
func TestNewLeaderStartsWithNothingOutstanding(t *testing.T) {
	n := flowLeader(t, 1)
	propose(t, n, 2)
	drain(n) // outstanding, and never answered
	n.Step(Message{Type: MsgApp, From: 2, To: 1, Term: n.term + 1})
	drain(n)
	if n.state != Follower {
		t.Fatalf("state = %v, want follower", n.state)
	}
	n.Tick()
	for i := 0; i < 20 && n.state != Candidate; i++ {
		n.Tick()
	}
	drain(n)
	n.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: n.term, Granted: true})
	msgs := drain(n)
	for _, p := range []ID{2, 3} {
		got := shapes(to(msgs, p))
		if len(got) != 1 || got[0].entries != 1 {
			t.Fatalf("new leader sent node %d %v, want its no-op", p, got)
		}
	}
}

// A read needs a quorum to answer a message sent after it was asked for, and a
// follower with a batch outstanding still gets one.
func TestReadCompletesWhileABatchIsOutstanding(t *testing.T) {
	n := flowLeader(t, 1)
	propose(t, n, 1)
	drain(n)
	if err := n.ReadIndex([]byte("r")); err != nil {
		t.Fatal(err)
	}
	msgs := to(drain(n), 2)
	if len(msgs) != 1 || len(msgs[0].Entries) != 0 || msgs[0].ReadRound == 0 {
		t.Fatalf("sent %+v, want one empty AppendEntries carrying the round", msgs)
	}
	n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: n.term, Success: true,
		MatchIndex: msgs[0].PrevLogIndex, ReadRound: msgs[0].ReadRound})
	rd := n.Ready()
	if len(rd.ReadStates) != 1 {
		t.Fatalf("read states = %v, want the read confirmed", rd.ReadStates)
	}
	if len(rd.Messages) != 0 {
		t.Fatalf("the answer to the heartbeat sent %v", shapes(rd.Messages))
	}
}

// The leader cannot place a heartbeat below its own offset.
func TestHeartbeatStaysAtOrAboveTheOffset(t *testing.T) {
	n := flowLeader(t, 1, 1, 1)
	propose(t, n, 2)
	drain(n)
	n.match[n.peerIndex(2)] = 1
	ackFrom(n, 3, 6)
	drain(n)
	if err := n.Compact(4, nil); err != nil {
		t.Fatal(err)
	}
	got := shapes(to(tick(n, 2), 2))
	if len(got) != 1 || got[0] != (shape{4, 0}) {
		t.Fatalf("heartbeat = %v, want no entries after index 4", got)
	}
}
