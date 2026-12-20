package raft

import "testing"

// zeroRand always picks the smallest timeout, which keeps tests predictable.
type zeroRand struct{}

func (zeroRand) Intn(int) int { return 0 }

// mkLog builds a valid chained log whose i-th entry has term terms[i].
func mkLog(terms ...uint64) []Entry {
	var out []Entry
	var prev Hash
	for i, t := range terms {
		e := NewEntry(prev, t, uint64(i+1), []byte{byte(i + 1)})
		out = append(out, e)
		prev = e.Hash
	}
	return out
}

// newTestNode builds node id in a cluster of ids 1..n with the given log.
func newTestNode(t *testing.T, id ID, n int, hs HardState, terms ...uint64) *Node {
	t.Helper()
	var peers []ID
	for i := 1; i <= n; i++ {
		peers = append(peers, ID(i))
	}
	node, err := New(Config{ID: id, Peers: peers, ElectionTick: 10, HeartbeatTick: 2, Rand: zeroRand{}},
		Restored{HardState: hs, Entries: mkLog(terms...)})
	if err != nil {
		t.Fatal(err)
	}
	return node
}

// drain returns the node's outgoing messages.
func drain(n *Node) []Message { return n.Ready().Messages }

// lastTermOf returns term of last entry of mkLog(terms...).
func lastOf(terms []uint64) (idx, term uint64) {
	if len(terms) == 0 {
		return 0, 0
	}
	return uint64(len(terms)), terms[len(terms)-1]
}

// become drives a node to leader of its current-or-next term by campaigning and
// granting votes from every peer.
func become(t *testing.T, n *Node) {
	t.Helper()
	for i := 0; i < 20 && n.state != Leader; i++ {
		n.Tick()
		if n.state == Candidate {
			for _, p := range n.peers {
				if p != n.id {
					n.Step(Message{Type: MsgVoteResp, From: p, To: n.id, Term: n.term, Granted: true})
				}
			}
		}
	}
	if n.state != Leader {
		t.Fatalf("node %d did not become leader", n.id)
	}
}
