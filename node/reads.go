package node

import (
	"context"
	"encoding/binary"

	"github.com/tejalgoyal2/chainlog/raft"
)

// pendingRead is a client Read waiting for its ReadIndex answer. It lives in
// Node.reads from startRead until the read is served or failed.
type pendingRead struct {
	term     uint64          // the term the read was issued in
	ctx      context.Context // the caller's, so an abandoned read can be dropped
	res      chan<- readResult
	released bool   // the leadership check passed and index is set
	index    uint64 // the log must be applied through here before answering
}

type readResult struct {
	ReadResult
	err error
}

// startRead registers a read and hands it to raft. It runs on the node's
// goroutine.
func (n *Node) startRead(ctx context.Context) (<-chan readResult, error) {
	if n.rn.Status().State != raft.Leader {
		return nil, n.notLeader()
	}
	n.readSeq++
	id := binary.BigEndian.AppendUint64(nil, n.readSeq)
	if err := n.rn.ReadIndex(id); err != nil {
		return nil, n.notLeader()
	}
	ch := make(chan readResult, 1)
	n.reads[string(id)] = &pendingRead{term: n.term, ctx: ctx, res: ch}
	return ch, nil
}

// releaseReads takes the ReadStates raft produced: the leadership check for
// those reads has passed, and each now waits only for the state machine to
// reach its index.
func (n *Node) releaseReads(states []raft.ReadState) {
	for _, rs := range states {
		if pr := n.reads[string(rs.Ctx)]; pr != nil {
			pr.released, pr.index = true, rs.Index
		}
	}
}

// serveReads answers every released read whose index has been applied. The
// answer is the state machine as it is now, which is at or past the index.
func (n *Node) serveReads() {
	for id, pr := range n.reads {
		if pr.released && pr.index <= n.sm.length() {
			delete(n.reads, id)
			pr.res <- readResult{ReadResult: ReadResult{Length: n.sm.length(), Head: n.sm.head()}}
		}
	}
}

// failReads is the host's half of the ReadIndex contract. The raft core drops
// the reads it is holding when its node stops being leader, without telling
// anyone, so a read that was never answered would wait for its caller's
// timeout. The rule here: a read lives only in the term it was issued in. When
// the node is no longer leader, or is leader of a later term, every read still
// waiting is failed with a NotLeaderError so the client moves to the new
// leader at once. Reads whose caller has gone away are dropped here too, which
// bounds the map on a leader that is cut off and never steps down.
//
// Call it after serveReads, so a read that can be answered is answered rather
// than failed.
func (n *Node) failReads() {
	if len(n.reads) == 0 {
		return
	}
	deposed := n.rn.Status().State != raft.Leader
	for id, pr := range n.reads {
		switch {
		case deposed || pr.term != n.term:
			delete(n.reads, id)
			pr.res <- readResult{err: n.notLeader()}
		case pr.ctx.Err() != nil:
			delete(n.reads, id)
		}
	}
}

// notLeader builds the error for a request this node cannot serve.
func (n *Node) notLeader() error {
	return &NotLeaderError{Leader: n.rn.Status().Leader}
}
