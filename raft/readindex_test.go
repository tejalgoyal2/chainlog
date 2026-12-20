package raft

import (
	"bytes"
	"testing"
)

// leaderOf5 returns a leader of a five-node cluster whose no-op (index 1) is
// not yet committed, with its outgoing messages drained.
func leaderOf5(t *testing.T) *Node {
	t.Helper()
	n := newTestNode(t, 1, 5, HardState{})
	become(t, n)
	n.Ready()
	return n
}

// ackApp answers peer p's latest AppendEntries as a follower that matches the
// leader through `match`, echoing round.
func ackApp(n *Node, p ID, match, round uint64) {
	n.Step(Message{Type: MsgAppResp, From: p, To: n.id, Term: n.term, Success: true, MatchIndex: match, ReadRound: round})
}

// commitNoop commits the leader's no-op using acks from peers 2 and 3.
func commitNoop(n *Node) {
	ackApp(n, 2, n.log.lastIndex(), 0)
	ackApp(n, 3, n.log.lastIndex(), 0)
	n.Ready()
}

func roundOf(t *testing.T, msgs []Message) uint64 {
	t.Helper()
	var round uint64
	for _, m := range msgs {
		if m.Type == MsgApp && m.ReadRound != 0 {
			if round != 0 && round != m.ReadRound {
				t.Fatalf("heartbeats carry different rounds: %d and %d", round, m.ReadRound)
			}
			round = m.ReadRound
		}
	}
	return round
}

func TestReadIndexFollowerRefuses(t *testing.T) {
	n := newTestNode(t, 2, 3, HardState{})
	if err := n.ReadIndex([]byte("a")); err != ErrNotLeader {
		t.Fatalf("follower ReadIndex = %v, want ErrNotLeader", err)
	}
	if n.HasReady() {
		t.Fatal("a refused read left output behind")
	}
}

// The no-op has not committed, so the leader's commit index may be behind what
// the previous leader acknowledged. No heartbeat may go out for the read and no
// ReadState may appear, however many peers answer ordinary heartbeats.
func TestReadWaitsForCommitInTerm(t *testing.T) {
	n := leaderOf5(t)
	if err := n.ReadIndex([]byte("a")); err != nil {
		t.Fatal(err)
	}
	rd := n.Ready()
	if roundOf(t, rd.Messages) != 0 || len(rd.ReadStates) != 0 {
		t.Fatalf("read started before the no-op committed: %+v", rd)
	}
	// Round-0 answers (plain heartbeats) must not count as confirmation.
	ackApp(n, 2, 0, 0)
	ackApp(n, 3, 0, 0)
	ackApp(n, 4, 0, 0)
	if rd := n.Ready(); len(rd.ReadStates) != 0 {
		t.Fatalf("plain heartbeat answers released a read: %+v", rd.ReadStates)
	}
	// The no-op commits: the read now starts a round and takes that commit index.
	ackApp(n, 2, 1, 0)
	ackApp(n, 3, 1, 0)
	rd = n.Ready()
	round := roundOf(t, rd.Messages)
	if round == 0 || len(rd.ReadStates) != 0 {
		t.Fatalf("want a read round and no ReadState yet, got round=%d states=%v", round, rd.ReadStates)
	}
	ackApp(n, 2, 1, round)
	ackApp(n, 3, 1, round)
	rd = n.Ready()
	if len(rd.ReadStates) != 1 || rd.ReadStates[0].Index != 1 || !bytes.Equal(rd.ReadStates[0].Ctx, []byte("a")) {
		t.Fatalf("want ReadState{1, a}, got %+v", rd.ReadStates)
	}
}

// A leader in a minority partition keeps believing it leads. Whatever it hears
// (nothing, too few answers, answers to old rounds, answers from a lower term)
// it must never emit a ReadState.
func TestStaleLeaderNeverEmitsReadState(t *testing.T) {
	n := leaderOf5(t)
	commitNoop(n)
	if err := n.ReadIndex([]byte("stale")); err != nil {
		t.Fatal(err)
	}
	round := roundOf(t, n.Ready().Messages)
	if round == 0 {
		t.Fatal("no read round started")
	}
	for tick := 0; tick < 200; tick++ { // heartbeats repeat, nobody answers
		n.Tick()
		if rd := n.Ready(); len(rd.ReadStates) != 0 {
			t.Fatalf("tick %d: ReadState emitted with no quorum: %+v", tick, rd.ReadStates)
		}
	}
	ackApp(n, 2, 1, round) // self + one peer is 2 of 5
	if rd := n.Ready(); len(rd.ReadStates) != 0 {
		t.Fatalf("2 of 5 confirmed a read: %+v", rd.ReadStates)
	}
	ackApp(n, 2, 1, round) // the same peer twice is still one peer
	if rd := n.Ready(); len(rd.ReadStates) != 0 {
		t.Fatalf("a duplicated answer counted twice: %+v", rd.ReadStates)
	}
	ackApp(n, 3, 1, round+7) // not the round in flight
	ackApp(n, 4, 1, 0)       // a plain heartbeat answer
	if rd := n.Ready(); len(rd.ReadStates) != 0 {
		t.Fatalf("answers to other rounds confirmed a read: %+v", rd.ReadStates)
	}
	// The majority side elected a successor: this node learns of the new term
	// and steps down. The read must be abandoned, not served late.
	n.Step(Message{Type: MsgAppResp, From: 3, To: 1, Term: n.term + 1, ReadRound: round})
	if rd := n.Ready(); len(rd.ReadStates) != 0 || n.state != Follower {
		t.Fatalf("after losing leadership: state=%v states=%+v", n.state, rd.ReadStates)
	}
	if err := n.ReadIndex([]byte("late")); err != ErrNotLeader {
		t.Fatalf("deposed leader ReadIndex = %v", err)
	}
}

// A late answer from an older term must not confirm a read in a newer one.
func TestReadIgnoresAnswersFromOlderTerm(t *testing.T) {
	n := leaderOf5(t)
	commitNoop(n)
	if err := n.ReadIndex([]byte("x")); err != nil {
		t.Fatal(err)
	}
	round := roundOf(t, n.Ready().Messages)
	for _, p := range []ID{2, 3, 4} {
		n.Step(Message{Type: MsgAppResp, From: p, To: 1, Term: n.term - 1, Success: true, MatchIndex: 1, ReadRound: round})
	}
	if rd := n.Ready(); len(rd.ReadStates) != 0 {
		t.Fatalf("older-term answers confirmed a read: %+v", rd.ReadStates)
	}
}

// Reads that arrive while a round is in flight share the next round. Each
// keeps the commit index it saw when it was asked.
func TestReadsBatch(t *testing.T) {
	n := leaderOf5(t)
	commitNoop(n)

	n.ReadIndex([]byte("r1")) // starts round 1 at commit 1
	round1 := roundOf(t, n.Ready().Messages)

	// Two more writes commit while round 1 is in flight.
	n.Propose([]byte("w2"))
	n.Propose([]byte("w3"))
	n.Ready()
	n.ReadIndex([]byte("r2")) // asked at commit 1
	ackApp(n, 2, 3, 0)
	ackApp(n, 3, 3, 0) // commit moves to 3
	n.Ready()
	n.ReadIndex([]byte("r3")) // asked at commit 3

	// Round 1 completes: only r1 is released, and r2+r3 start round 2.
	ackApp(n, 2, 3, round1)
	ackApp(n, 3, 3, round1)
	rd := n.Ready()
	if len(rd.ReadStates) != 1 || string(rd.ReadStates[0].Ctx) != "r1" || rd.ReadStates[0].Index != 1 {
		t.Fatalf("round 1 should release exactly r1 at index 1, got %+v", rd.ReadStates)
	}
	round2 := roundOf(t, rd.Messages)
	if round2 != round1+1 {
		t.Fatalf("queued reads should start round %d, got %d", round1+1, round2)
	}

	ackApp(n, 4, 3, round2)
	ackApp(n, 5, 3, round2)
	ackApp(n, 2, 3, round2)
	rd = n.Ready()
	if len(rd.ReadStates) != 2 {
		t.Fatalf("round 2 should release r2 and r3, got %+v", rd.ReadStates)
	}
	for i, want := range []struct {
		ctx   string
		index uint64
	}{{"r2", 1}, {"r3", 3}} {
		got := rd.ReadStates[i]
		if string(got.Ctx) != want.ctx || got.Index != want.index {
			t.Errorf("ReadStates[%d] = {%d %s}, want {%d %s}", i, got.Index, got.Ctx, want.index, want.ctx)
		}
	}
}

// Many reads at once cost one extra round, not one round each.
func TestBurstOfReadsUsesTwoRounds(t *testing.T) {
	n := leaderOf5(t)
	commitNoop(n)
	for i := 0; i < 20; i++ {
		n.ReadIndex([]byte{byte(i)})
	}
	round1 := roundOf(t, n.Ready().Messages)
	ackApp(n, 2, 1, round1)
	ackApp(n, 3, 1, round1)
	rd := n.Ready()
	if len(rd.ReadStates) != 1 {
		t.Fatalf("round 1 should hold the first read only, got %d", len(rd.ReadStates))
	}
	round2 := roundOf(t, rd.Messages)
	ackApp(n, 2, 1, round2)
	ackApp(n, 3, 1, round2)
	if got := len(n.Ready().ReadStates); got != 19 {
		t.Fatalf("round 2 should release the other 19 reads, got %d", got)
	}
}

// Leadership lost and regained: reads from the first reign are gone, and old
// round numbers cannot confirm new reads.
func TestReadsDroppedOnLeadershipLoss(t *testing.T) {
	n := leaderOf5(t)
	commitNoop(n)
	n.ReadIndex([]byte("old"))
	roundOf(t, n.Ready().Messages)
	n.Step(Message{Type: MsgVote, From: 2, To: 1, Term: n.term + 1, LastLogIndex: 1, LastLogTerm: n.term})
	n.Ready()
	if n.state != Follower || n.round != nil || len(n.readQueue) != 0 {
		t.Fatalf("read state survived losing leadership: state=%v", n.state)
	}
	become(t, n)
	n.Ready()
	commitNoop(n)
	n.ReadIndex([]byte("new"))
	newRound := roundOf(t, n.Ready().Messages)
	ackApp(n, 3, n.log.lastIndex(), newRound)
	ackApp(n, 4, n.log.lastIndex(), newRound)
	rd := n.Ready()
	if len(rd.ReadStates) != 1 || string(rd.ReadStates[0].Ctx) != "new" {
		t.Fatalf("want only the new read, got %+v", rd.ReadStates)
	}
}

func TestSingleNodeReadIsImmediate(t *testing.T) {
	n := newTestNode(t, 1, 1, HardState{})
	become(t, n)
	n.Ready()
	if err := n.ReadIndex([]byte("solo")); err != nil {
		t.Fatal(err)
	}
	rd := n.Ready()
	if len(rd.ReadStates) != 1 || rd.ReadStates[0].Index != 1 {
		t.Fatalf("want an immediate ReadState at index 1, got %+v", rd.ReadStates)
	}
}

// A follower echoes the round on accepting and on rejecting, because either
// reply shows it follows this leader in this term.
func TestFollowerEchoesReadRound(t *testing.T) {
	f := newTestNode(t, 2, 3, HardState{Term: 1}, 1)
	f.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 1, PrevLogIndex: 1, PrevLogTerm: 1, PrevHash: f.log.hash(1), ReadRound: 9})
	f.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 1, PrevLogIndex: 5, PrevLogTerm: 1, ReadRound: 10})
	msgs := drain(f)
	if len(msgs) != 2 || msgs[0].ReadRound != 9 || !msgs[0].Success || msgs[1].ReadRound != 10 || msgs[1].Success {
		t.Fatalf("replies do not echo the round: %+v", msgs)
	}
}
