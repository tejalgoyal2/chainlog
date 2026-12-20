package node

import (
	"context"

	"github.com/tejalgoyal2/chainlog/raft"
	"github.com/tejalgoyal2/chainlog/store"
)

// Append proposes data with no client session and returns once the entry is
// applied here with the term it was proposed in, which means a quorum stored
// it. It is AppendOnce with client id 0: a retry after a timeout can duplicate.
func (n *Node) Append(ctx context.Context, data []byte) (raft.Entry, error) {
	r, err := n.AppendOnce(ctx, 0, 0, data)
	return r.Entry, err
}

// AppendResult is the outcome of an AppendOnce.
type AppendResult struct {
	Entry raft.Entry
	// Duplicate is true when the request had already been applied. Entry is
	// then the first appearance, not a new entry.
	Duplicate bool
}

// AppendOnce appends data for client session (clientID, seq) and returns once
// the entry is applied with the term it was proposed in, which means a quorum
// stored it.
//
// A client sends one request at a time and gives each a larger seq than the
// last, reusing the same seq when it retries. If that request was already
// applied, the answer is the original entry with Duplicate set, and the log
// gains nothing. If the retry races the original, which has not been applied
// yet, both reach the log and the later one is marked a duplicate when it is
// applied: see auditLog.apply. A seq older than the client's latest returns
// ErrStaleSeq. Client id 0 has no session.
//
// If a different entry shows up at the proposed index, a new leader replaced
// ours before the write committed: AppendOnce returns ErrOverwritten and the
// write did not happen. A context that ends first gives no answer either way;
// the entry may still commit, which is the case sessions exist for. A node that
// is not the leader returns ErrNotLeader.
//
// The request goes to the node's proposal queue rather than running as a
// query, so that every request queued while the loop was busy (usually in a
// disk write) is proposed before the next Ready: see drainInputs.
func (n *Node) AppendOnce(ctx context.Context, clientID, seq uint64, data []byte) (AppendResult, error) {
	if len(data) == 0 {
		return AppendResult{}, raft.ErrEmptyCommand
	}
	if len(data) > MaxEntryData {
		return AppendResult{}, ErrTooLarge
	}
	res := make(chan appendResult, 1)
	p := proposal{clientID: clientID, seq: seq, data: encodePayload(clientID, seq, data), res: res}
	select {
	case n.proposals <- p:
	case <-ctx.Done():
		return AppendResult{}, ctx.Err()
	case <-n.done:
		return AppendResult{}, ErrStopped
	}
	select {
	case r := <-res:
		return AppendResult{Entry: r.entry, Duplicate: r.duplicate}, r.err
	case <-ctx.Done():
		return AppendResult{}, ctx.Err()
	case <-n.done:
		return AppendResult{}, ErrStopped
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
	// Duplicates counts applied entries that repeated a request already applied
	// (or were superseded by a later one). They are in the log and in Length.
	Duplicates uint64
	// Snapshots counts log compactions this node has done, and Installed the
	// snapshots it adopted from a leader. InstallErrors counts snapshot
	// transfers that were refused or failed.
	Snapshots     uint64
	Installed     uint64
	InstallErrors uint64
}

// Status reports the node's role, term, commit point and applied head. It
// works on any node.
func (n *Node) Status(ctx context.Context) (Status, error) {
	return ask(ctx, n, func() (Status, error) {
		return Status{Status: n.rn.Status(), Length: n.sm.length(), Head: n.sm.head(), Duplicates: n.sm.dups,
			Snapshots: n.snapshots, Installed: n.installed, InstallErrors: n.installErrors}, nil
	})
}

// VerifyResult is the outcome of re-hashing the applied log.
type VerifyResult struct {
	Checked  uint64
	Tampered *raft.TamperError // nil when the whole chain verifies
}

// Verify re-hashes every applied entry on this node, reading them back from the
// audit store, and reports the first index that does not verify. It works on
// any node.
//
// The reading and hashing run on the caller's goroutine, not the node's:
// applied entries are never modified in place and the store is safe for
// concurrent readers, so a long log cannot stall replication.
func (n *Node) Verify(ctx context.Context) (VerifyResult, error) {
	length, err := ask(ctx, n, func() (uint64, error) { return n.sm.length(), nil })
	if err != nil {
		return VerifyResult{}, err
	}
	checked, bad, err := store.Verify(n.sm.st, length)
	if err != nil {
		return VerifyResult{}, err
	}
	return VerifyResult{Checked: checked, Tampered: bad}, nil
}

// MaxEntriesPerRead caps the entries one Entries call returns.
const MaxEntriesPerRead = 4096

// Entries returns up to limit applied entries starting at index from (1-based;
// 0 means 1), in index order, capped at MaxEntriesPerRead. It works on any node
// and is how a checker compares replicas entry by entry, and how a node that
// needs a snapshot reads the entries it is missing. They are read from the audit
// store, so the whole log is served however much of it the Raft log has
// compacted. Like Verify it reads on the caller's goroutine.
func (n *Node) Entries(ctx context.Context, from uint64, limit int) ([]raft.Entry, error) {
	if _, err := ask(ctx, n, func() (struct{}, error) { return struct{}{}, nil }); err != nil {
		return nil, err
	}
	if from == 0 {
		from = 1
	}
	if limit <= 0 || limit > MaxEntriesPerRead {
		limit = MaxEntriesPerRead
	}
	return n.sm.st.Read(from, limit)
}
