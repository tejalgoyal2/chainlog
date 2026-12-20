package raft

import (
	"math/rand"
	"testing"
)

// fixedRand always returns v, so a node's election timeout is ElectionTick+v.
type fixedRand struct{ v int }

func (f fixedRand) Intn(int) int { return f.v }

// newPVNode is newTestNode with the pre-vote and CheckQuorum options set and a
// fixed timeout of 10+jitter ticks.
func newPVNode(t *testing.T, id ID, n int, hs HardState, preVote, checkQuorum bool, jitter int, terms ...uint64) *Node {
	t.Helper()
	var peers []ID
	for i := 1; i <= n; i++ {
		peers = append(peers, ID(i))
	}
	node, err := New(Config{
		ID: id, Peers: peers, ElectionTick: 10, HeartbeatTick: 2, Rand: fixedRand{jitter},
		PreVote: preVote, CheckQuorum: checkQuorum,
	}, Restored{HardState: hs, Entries: mkLog(terms...)})
	if err != nil {
		t.Fatal(err)
	}
	return node
}

func TestPreVoteGranting(t *testing.T) {
	// Receiver 2 is in term 2 with log terms [1,1,2]. leaderAge is how many
	// ticks ago it last heard from leader 3 in term 2; -1 means never.
	tests := []struct {
		name      string
		votedFor  ID
		leaderAge int
		req       Message
		wantGrant bool
		wantTerm  uint64 // the response's term
	}{
		{"next term, equal log", 0, -1, Message{Term: 3, LastLogIndex: 3, LastLogTerm: 2}, true, 3},
		{"next term, longer log", 0, -1, Message{Term: 3, LastLogIndex: 5, LastLogTerm: 2}, true, 3},
		{"far-off term is still only asked about", 0, -1, Message{Term: 40, LastLogIndex: 3, LastLogTerm: 2}, true, 40},
		{"higher last term but shorter log", 0, -1, Message{Term: 3, LastLogIndex: 1, LastLogTerm: 3}, true, 3},
		{"log shorter, same last term", 0, -1, Message{Term: 3, LastLogIndex: 2, LastLogTerm: 2}, false, 2},
		{"last term lower, longer log", 0, -1, Message{Term: 3, LastLogIndex: 9, LastLogTerm: 1}, false, 2},
		{"our vote for another node does not matter", 3, -1, Message{Term: 3, LastLogIndex: 3, LastLogTerm: 2}, true, 3},
		{"leader heard this tick", 0, 0, Message{Term: 3, LastLogIndex: 3, LastLogTerm: 2}, false, 2},
		{"leader heard 9 ticks ago", 0, 9, Message{Term: 3, LastLogIndex: 3, LastLogTerm: 2}, false, 2},
		{"leader heard 10 ticks ago", 0, 10, Message{Term: 3, LastLogIndex: 3, LastLogTerm: 2}, true, 3},
		{"asked about our own term", 0, -1, Message{Term: 2, LastLogIndex: 3, LastLogTerm: 2}, false, 2},
		{"asked about an older term", 0, -1, Message{Term: 1, LastLogIndex: 3, LastLogTerm: 2}, false, 2},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// A timeout of 40 ticks keeps the receiver from campaigning while
			// the test ages its leader.
			n := newPVNode(t, 2, 3, HardState{Term: 2, VotedFor: tc.votedFor}, true, false, 30, 1, 1, 2)
			n.Ready()
			if tc.leaderAge >= 0 {
				n.Step(Message{Type: MsgApp, From: 3, To: 2, Term: 2})
				for i := 0; i < tc.leaderAge; i++ {
					n.Tick()
				}
				n.Ready()
			}
			elapsed := n.electionElapsed
			m := tc.req
			m.Type, m.From, m.To = MsgPreVote, 1, 2
			n.Step(m)
			rd := n.Ready()
			if len(rd.Messages) != 1 || rd.Messages[0].Type != MsgPreVoteResp {
				t.Fatalf("want one PreVoteResp, got %+v", rd.Messages)
			}
			if got := rd.Messages[0]; got.Granted != tc.wantGrant || got.Term != tc.wantTerm {
				t.Fatalf("granted=%v term=%d, want granted=%v term=%d", got.Granted, got.Term, tc.wantGrant, tc.wantTerm)
			}
			if rd.HardState != nil || n.term != 2 || n.votedFor != tc.votedFor {
				t.Fatalf("a pre-vote changed the receiver: term=%d votedFor=%d hardstate=%v", n.term, n.votedFor, rd.HardState)
			}
			if n.electionElapsed != elapsed || n.state != Follower {
				t.Fatal("a pre-vote reset the receiver's election timer or role")
			}
		})
	}
}

// A pre-vote for a term far ahead must not make the receiver adopt it, and the
// receiver must still hand out its real vote for the next term afterwards.
func TestPreVoteNeverChangesTermOrVote(t *testing.T) {
	n := newPVNode(t, 2, 3, HardState{Term: 2, VotedFor: 3}, true, true, 30, 1, 1, 2)
	for _, term := range []uint64{3, 9, 1000} {
		n.Step(Message{Type: MsgPreVote, From: 1, To: 2, Term: term, LastLogIndex: 3, LastLogTerm: 2})
	}
	rd := n.Ready()
	if rd.HardState != nil || n.term != 2 || n.votedFor != 3 {
		t.Fatalf("term=%d votedFor=%d hardstate=%v after three pre-votes", n.term, n.votedFor, rd.HardState)
	}
	if len(rd.Messages) != 3 {
		t.Fatalf("got %d replies, want 3", len(rd.Messages))
	}
	n.Step(Message{Type: MsgVote, From: 1, To: 2, Term: 3, LastLogIndex: 3, LastLogTerm: 2})
	rd = n.Ready()
	if n.term != 3 || n.votedFor != 1 || len(rd.Messages) != 1 || !rd.Messages[0].Granted {
		t.Fatalf("real vote for term 3 not granted afterwards: term=%d votedFor=%d msgs=%+v", n.term, n.votedFor, rd.Messages)
	}
}

func TestPreVoteMajorityBeforeTermIncrements(t *testing.T) {
	n := newPVNode(t, 1, 5, HardState{Term: 4, VotedFor: 2}, true, false, 0)
	n.Ready()
	for i := 0; i < 10; i++ {
		n.Tick()
	}
	if n.state != PreCandidate || n.term != 4 || n.votedFor != 2 {
		t.Fatalf("state=%v term=%d votedFor=%d, want pre-candidate in term 4 still voting for 2", n.state, n.term, n.votedFor)
	}
	rd := n.Ready()
	if rd.HardState != nil {
		t.Fatalf("pre-candidate persisted %+v", rd.HardState)
	}
	if len(rd.Messages) != 4 {
		t.Fatalf("sent %d messages, want 4 pre-votes", len(rd.Messages))
	}
	for _, m := range rd.Messages {
		if m.Type != MsgPreVote || m.Term != 5 {
			t.Fatalf("message %v, want a PreVote for term 5", m)
		}
	}
	grant := func(from ID, term uint64) {
		n.Step(Message{Type: MsgPreVoteResp, From: from, To: 1, Term: term, Granted: true})
	}
	grant(2, 5)
	grant(2, 5) // a duplicate must not count twice
	n.Step(Message{Type: MsgPreVoteResp, From: 3, To: 1, Term: 4})
	grant(4, 3) // an answer about another term does not count
	if n.state != PreCandidate || n.term != 4 {
		t.Fatalf("state=%v term=%d after 2 of 5 pre-votes", n.state, n.term)
	}
	grant(5, 5)
	if n.state != Candidate || n.term != 5 || n.votedFor != 1 {
		t.Fatalf("state=%v term=%d votedFor=%d after 3 of 5 pre-votes, want candidate in term 5", n.state, n.term, n.votedFor)
	}
	rd = n.Ready()
	if rd.HardState == nil || *rd.HardState != (HardState{Term: 5, VotedFor: 1}) {
		t.Fatalf("hard state %+v, want term 5 voted for self", rd.HardState)
	}
	if len(rd.Messages) != 4 || rd.Messages[0].Type != MsgVote || rd.Messages[0].Term != 5 {
		t.Fatalf("messages %+v, want 4 votes for term 5", rd.Messages)
	}
}

func TestPreCandidateTerms(t *testing.T) {
	campaign := func() *Node {
		n := newPVNode(t, 1, 3, HardState{Term: 4}, true, false, 0)
		for i := 0; i < 10; i++ {
			n.Tick()
		}
		n.Ready()
		return n
	}
	t.Run("a refusal from a newer term is adopted", func(t *testing.T) {
		n := campaign()
		n.Step(Message{Type: MsgPreVoteResp, From: 2, To: 1, Term: 7})
		if n.state != Follower || n.term != 7 {
			t.Fatalf("state=%v term=%d, want follower in term 7", n.state, n.term)
		}
	})
	t.Run("a refusal for our own term changes nothing", func(t *testing.T) {
		n := campaign()
		n.Step(Message{Type: MsgPreVoteResp, From: 2, To: 1, Term: 4})
		if n.state != PreCandidate || n.term != 4 {
			t.Fatalf("state=%v term=%d, want pre-candidate in term 4", n.state, n.term)
		}
	})
	t.Run("a grant is never adopted as a term", func(t *testing.T) {
		n := newPVNode(t, 1, 3, HardState{Term: 4}, true, false, 0)
		n.Step(Message{Type: MsgPreVoteResp, From: 2, To: 1, Term: 9, Granted: true})
		if n.state != Follower || n.term != 4 {
			t.Fatalf("state=%v term=%d, want a follower still in term 4", n.state, n.term)
		}
	})
	t.Run("a leader of our term ends the round", func(t *testing.T) {
		n := campaign()
		n.Step(Message{Type: MsgApp, From: 2, To: 1, Term: 4})
		if n.state != Follower || n.leader != 2 || n.term != 4 {
			t.Fatalf("state=%v leader=%d term=%d", n.state, n.leader, n.term)
		}
	})
	t.Run("a timeout starts another round at the same term", func(t *testing.T) {
		n := campaign()
		for i := 0; i < 10; i++ {
			n.Tick()
		}
		rd := n.Ready()
		if n.state != PreCandidate || n.term != 4 || len(rd.Messages) != 2 || rd.Messages[0].Term != 5 {
			t.Fatalf("state=%v term=%d msgs=%+v", n.state, n.term, rd.Messages)
		}
	})
	t.Run("a single node needs no pre-vote", func(t *testing.T) {
		n := newPVNode(t, 1, 1, HardState{}, true, false, 0)
		for i := 0; i < 10; i++ {
			n.Tick()
		}
		if n.state != Leader || n.term != 1 {
			t.Fatalf("state=%v term=%d, want leader in term 1", n.state, n.term)
		}
	})
}

// The follower rules of CheckQuorum: a node that recently heard from a leader
// refuses to be disturbed by a candidate for a newer term.
func TestRecentLeaderRefusesVotes(t *testing.T) {
	vote := Message{Type: MsgVote, From: 1, To: 2, Term: 5, LastLogIndex: 3, LastLogTerm: 2}
	tests := []struct {
		name        string
		checkQuorum bool
		age         int // ticks since the leader's AppendEntries
		wantIgnored bool
	}{
		{"just heard the leader", true, 0, true},
		{"nine ticks ago", true, 9, true},
		{"ten ticks ago", true, 10, false},
		{"just heard the leader, CheckQuorum off", false, 0, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			n := newPVNode(t, 2, 3, HardState{Term: 2}, false, tc.checkQuorum, 30, 1, 1, 2)
			n.Step(Message{Type: MsgApp, From: 3, To: 2, Term: 2})
			for i := 0; i < tc.age; i++ {
				n.Tick()
			}
			n.Ready()
			n.Step(vote)
			rd := n.Ready()
			if tc.wantIgnored {
				if len(rd.Messages) != 0 || n.term != 2 || n.votedFor != 0 || rd.HardState != nil {
					t.Fatalf("vote not ignored: term=%d votedFor=%d msgs=%+v", n.term, n.votedFor, rd.Messages)
				}
				return
			}
			if n.term != 5 || n.votedFor != 1 || len(rd.Messages) != 1 || !rd.Messages[0].Granted {
				t.Fatalf("vote not granted: term=%d votedFor=%d msgs=%+v", n.term, n.votedFor, rd.Messages)
			}
		})
	}
	t.Run("a leader ignores it too", func(t *testing.T) {
		n := newPVNode(t, 1, 3, HardState{}, false, true, 0)
		become(t, n)
		n.Ready()
		n.Step(Message{Type: MsgVote, From: 2, To: 1, Term: n.term + 3, LastLogIndex: 9, LastLogTerm: 9})
		if n.state != Leader || len(n.Ready().Messages) != 0 {
			t.Fatal("a leader with CheckQuorum on reacted to a vote request")
		}
	})
	t.Run("a pre-vote is refused by a leader", func(t *testing.T) {
		n := newPVNode(t, 1, 3, HardState{}, false, false, 0) // become() answers real votes only
		become(t, n)
		n.Ready()
		n.Step(Message{Type: MsgPreVote, From: 2, To: 1, Term: n.term + 1, LastLogIndex: 9, LastLogTerm: 9})
		ms := n.Ready().Messages
		if len(ms) != 1 || ms[0].Type != MsgPreVoteResp || ms[0].Granted {
			t.Fatalf("leader answered a pre-vote with %+v", ms)
		}
	})
}

// tcluster is a few nodes joined by an instant network that can be cut. Each
// node has its own seeded timeouts so elections are not simultaneous.
type tcluster struct {
	t       *testing.T
	nodes   []*Node
	blocked map[[2]ID]bool
	// maxTerm is the highest term any node has held, sampled after every step.
	maxTerm uint64
}

func newCluster(t *testing.T, size int, preVote, checkQuorum bool) *tcluster {
	c := &tcluster{t: t, blocked: map[[2]ID]bool{}}
	var peers []ID
	for i := 1; i <= size; i++ {
		peers = append(peers, ID(i))
	}
	for i := 1; i <= size; i++ {
		n, err := New(Config{
			ID: ID(i), Peers: peers, ElectionTick: 10, HeartbeatTick: 2, PreVote: preVote, CheckQuorum: checkQuorum,
			Rand: rand.New(rand.NewSource(int64(i) * 7919)),
		}, Restored{})
		if err != nil {
			t.Fatal(err)
		}
		c.nodes = append(c.nodes, n)
	}
	return c
}

func (c *tcluster) node(id ID) *Node { return c.nodes[id-1] }

// cut blocks the links between a and b in both directions.
func (c *tcluster) cut(a, b ID) { c.blocked[[2]ID{a, b}], c.blocked[[2]ID{b, a}] = true, true }

func (c *tcluster) isolate(id ID) {
	for _, n := range c.nodes {
		if n.id != id {
			c.cut(id, n.id)
		}
	}
}

func (c *tcluster) heal() { c.blocked = map[[2]ID]bool{} }

// settle delivers messages until the network is quiet.
func (c *tcluster) settle() {
	for round := 0; round < 1000; round++ {
		var msgs []Message
		for _, n := range c.nodes {
			msgs = append(msgs, n.Ready().Messages...)
			c.maxTerm = max(c.maxTerm, n.term)
		}
		if len(msgs) == 0 {
			return
		}
		for _, m := range msgs {
			if !c.blocked[[2]ID{m.From, m.To}] {
				c.node(m.To).Step(m)
			}
		}
	}
	c.t.Fatal("the network never went quiet")
}

func (c *tcluster) tick(n int) {
	for i := 0; i < n; i++ {
		for _, nd := range c.nodes {
			nd.Tick()
			c.settle()
		}
	}
}

func (c *tcluster) leader() *Node {
	var l *Node
	for _, n := range c.nodes {
		if n.state == Leader && (l == nil || n.term > l.term) {
			l = n
		}
	}
	return l
}

func (c *tcluster) elect() *Node {
	for i := 0; i < 200 && c.leader() == nil; i++ {
		c.tick(1)
	}
	if c.leader() == nil {
		c.t.Fatal("no leader after 200 ticks")
	}
	c.tick(5) // let the followers learn who it is
	return c.leader()
}

// A node that is cut off and comes back, with nothing new in the log, must not
// move anyone's term or unseat the leader.
func TestRejoiningNodeDoesNotDeposeLeader(t *testing.T) {
	for _, size := range []int{3, 5} {
		c := newCluster(t, size, true, true)
		leader := c.elect()
		termBefore := leader.term
		lone := ID(size)
		if lone == leader.id {
			lone--
		}
		c.isolate(lone)
		c.tick(300) // thirty election timeouts
		if got := c.node(lone).term; got != termBefore {
			t.Fatalf("%d nodes: the isolated node's term is %d, want %d", size, got, termBefore)
		}
		if c.node(lone).state != PreCandidate {
			t.Fatalf("%d nodes: the isolated node is %v, want pre-candidate", size, c.node(lone).state)
		}
		c.heal()
		c.tick(100)
		for _, n := range c.nodes {
			if n.term != termBefore {
				t.Fatalf("%d nodes: node %d is in term %d after the rejoin, want %d", size, n.id, n.term, termBefore)
			}
		}
		if c.leader() != leader {
			t.Fatalf("%d nodes: leadership moved from %d", size, leader.id)
		}
		if c.maxTerm != termBefore {
			t.Fatalf("%d nodes: some node reached term %d, want the run to stay in %d", size, c.maxTerm, termBefore)
		}
		if c.node(lone).state != Follower || c.node(lone).leader != leader.id {
			t.Fatalf("%d nodes: the rejoined node is %v following %d", size, c.node(lone).state, c.node(lone).leader)
		}
	}
}

// The same story with both options off ends the other way, which is what the
// test above guards against.
func TestRejoiningNodeDeposesLeaderWithoutPreVote(t *testing.T) {
	c := newCluster(t, 3, false, false)
	leader := c.elect()
	termBefore := leader.term
	lone := ID(3)
	if lone == leader.id {
		lone = 2
	}
	c.isolate(lone)
	c.tick(300)
	if c.node(lone).term <= termBefore+5 {
		t.Fatalf("isolated node's term is %d, want it far past %d", c.node(lone).term, termBefore)
	}
	c.heal()
	c.tick(100)
	if c.maxTerm <= termBefore+5 || leader.term <= termBefore+5 {
		t.Fatalf("leader term %d, max term %d: the leader was not pulled into the higher term", leader.term, c.maxTerm)
	}
}

// With a pre-vote majority possible, an election still happens when the leader
// really is gone.
func TestPreVoteStillElectsAfterLeaderLoss(t *testing.T) {
	c := newCluster(t, 5, true, true)
	old := c.elect()
	c.isolate(old.id)
	for i := 0; i < 100; i++ {
		c.tick(1)
		if l := c.leader(); l != nil && l.id != old.id && l.term > old.term {
			if l.term != old.term+1 {
				t.Fatalf("new leader's term is %d, want %d", l.term, old.term+1)
			}
			return
		}
	}
	t.Fatal("no new leader within 100 ticks of losing the old one")
}

func TestLeaderStepsDownWithoutAQuorum(t *testing.T) {
	t.Run("cut off from everyone", func(t *testing.T) {
		c := newCluster(t, 5, false, true)
		l := c.elect()
		c.isolate(l.id)
		ticks := 0
		for l.state == Leader && ticks < 100 {
			l.Tick()
			c.settle()
			ticks++
		}
		if l.state != Follower || ticks > 10 {
			t.Fatalf("leader state=%v after %d ticks, want a follower within an election timeout (10)", l.state, ticks)
		}
		if l.term != c.maxTerm || l.leader != 0 {
			t.Fatalf("term=%d leader=%d after stepping down", l.term, l.leader)
		}
	})
	t.Run("keeping only one follower of five", func(t *testing.T) {
		c := newCluster(t, 5, false, true)
		l := c.elect()
		kept := ID(1)
		if l.id == kept {
			kept = 2
		}
		for _, n := range c.nodes {
			if n.id != l.id && n.id != kept {
				c.cut(l.id, n.id)
			}
		}
		for i := 0; i < 10 && l.state == Leader; i++ {
			l.Tick()
			c.settle()
		}
		if l.state != Follower {
			t.Fatal("a leader reaching 2 of 5 nodes kept leading")
		}
	})
	t.Run("a majority still answers", func(t *testing.T) {
		c := newCluster(t, 5, false, true)
		l := c.elect()
		cut := 0
		for _, n := range c.nodes {
			if n.id != l.id && cut < 2 {
				c.cut(l.id, n.id)
				cut++
			}
		}
		for i := 0; i < 200; i++ {
			l.Tick()
			c.settle()
		}
		if l.state != Leader {
			t.Fatal("a leader that still reaches 3 of 5 nodes stepped down")
		}
	})
	t.Run("CheckQuorum off", func(t *testing.T) {
		c := newCluster(t, 5, false, false)
		l := c.elect()
		c.isolate(l.id)
		for i := 0; i < 200; i++ {
			l.Tick()
			c.settle()
		}
		if l.state != Leader {
			t.Fatal("a leader stepped down with CheckQuorum off")
		}
	})
}
