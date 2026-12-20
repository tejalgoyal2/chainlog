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
//
// The request goes to the node's proposal queue rather than running as a query,
// so that every request queued while the loop was busy (usually in a disk
// write) is proposed before the next Ready: see drainProposals.
func (n *Node) Append(ctx context.Context, data []byte) (raft.Entry, error) {
	if len(data) > MaxEntryData {
		return raft.Entry{}, ErrTooLarge
	}
	res := make(chan appendResult, 1)
	select {
	case n.proposals <- proposal{data: data, res: res}:
	case <-ctx.Done():
		return raft.Entry{}, ctx.Err()
	case <-n.done:
		return raft.Entry{}, ErrStopped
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

// Read returns the length and head hash of the applied log, linearizably: the
// result includes every write that was acknowledged before Read was called.
//
// It uses raft's ReadIndex. The leader confirms with a quorum that it is still
// leader, then the node waits until it has applied through the commit index it
// recorded, and answers from its own state. No log entry is written. A node
// that is not the leader returns ErrNotLeader, as does a leader that is
// deposed while the read waits: see failReads.
func (n *Node) Read(ctx context.Context) (ReadResult, error) {
	res, err := ask(ctx, n, func() (<-chan readResult, error) { return n.startRead(ctx) })
	if err != nil {
		return ReadResult{}, err
	}
	select {
	case r := <-res:
		return r.ReadResult, r.err
	case <-ctx.Done():
		return ReadResult{}, ctx.Err()
	case <-n.done:
		return ReadResult{}, ErrStopped
	}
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
