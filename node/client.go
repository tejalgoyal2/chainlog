package node

import (
	"context"

	"github.com/tejalgoyal2/chainlog/raft"
)

// Append proposes data and returns once the entry is applied here with the
// term it was proposed in. That means a quorum stored it.
//
// If a different entry shows up at the proposed index, a new leader replaced
// ours before the write committed: Append returns ErrOverwritten and the write
// did not happen. A context that ends first gives no answer either way; the
// entry may still commit, so a caller that retries after a timeout can
// duplicate. A node that is not the leader returns ErrNotLeader.
func (n *Node) Append(ctx context.Context, data []byte) (raft.Entry, error) {
	res, err := ask(ctx, n, func() (<-chan appendResult, error) {
		idx, term, err := n.rn.Propose(data)
		if err != nil {
			if err == raft.ErrNotLeader {
				return nil, ErrNotLeader
			}
			return nil, err
		}
		ch := make(chan appendResult, 1)
		n.waiters[idx] = waiter{term: term, res: ch}
		return ch, nil
	})
	if err != nil {
		return raft.Entry{}, err
	}
	select {
	case r := <-res:
		return r.entry, r.err
	case <-ctx.Done():
		return raft.Entry{}, ctx.Err()
	case <-n.done:
		return raft.Entry{}, ErrStopped
	}
}

// ReadResult describes the applied log at the moment of a read.
type ReadResult struct {
	Length uint64 // number of applied entries, no-ops included
	Head   raft.Hash
}

// Read returns the length and head hash of the applied log.
//
// TODO(readindex): this serves from whatever the node believes is the leader,
// so a deposed leader on the wrong side of a partition can return a stale
// head. When raft.Node.ReadIndex lands, replace the body of serveRead: submit
// ReadIndex with a unique context inside the closure, park the request in a
// map keyed by that context (as Append parks waiters by index), and answer it
// from ready() once Ready.ReadStates carries its index and the state machine
// has applied at least that far. Nothing outside serveRead changes.
func (n *Node) Read(ctx context.Context) (ReadResult, error) {
	return ask(ctx, n, n.serveRead)
}

func (n *Node) serveRead() (ReadResult, error) {
	if n.rn.Status().State != raft.Leader {
		return ReadResult{}, ErrNotLeader
	}
	return ReadResult{Length: n.sm.length(), Head: n.sm.head()}, nil
}

// Status is a snapshot of the node and its state machine.
type Status struct {
	raft.Status
	Length uint64 // applied entries
	Head   raft.Hash
}

// Status reports the node's role, term, commit point and applied head. It
// works on any node.
func (n *Node) Status(ctx context.Context) (Status, error) {
	return ask(ctx, n, func() (Status, error) {
		return Status{Status: n.rn.Status(), Length: n.sm.length(), Head: n.sm.head()}, nil
	})
}

// VerifyResult is the outcome of re-hashing the applied log.
type VerifyResult struct {
	Checked  uint64
	Tampered *raft.TamperError // nil when the whole chain verifies
}

// Verify re-hashes every applied entry on this node and reports the first
// index that does not verify. It works on any node.
//
// The hashing runs on the caller's goroutine, not the node's: applied entries
// are never modified in place, so a snapshot of the slice header is enough and
// a long log cannot stall replication.
func (n *Node) Verify(ctx context.Context) (VerifyResult, error) {
	ents, err := ask(ctx, n, func() ([]raft.Entry, error) { return n.sm.ents, nil })
	if err != nil {
		return VerifyResult{}, err
	}
	return VerifyResult{Checked: uint64(len(ents)), Tampered: raft.Verify(ents)}, nil
}
