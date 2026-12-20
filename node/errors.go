package node

import (
	"errors"
	"fmt"

	"github.com/tejalgoyal2/chainlog/raft"
)

// Errors returned to clients. All three are safe to retry on another node or
// later, with the caveat on ErrOverwritten.
var (
	// ErrNotLeader means this node cannot serve the request. Try another node.
	ErrNotLeader = errors.New("node: not the leader")
	// ErrOverwritten means the entry this node proposed was replaced by a
	// different entry at the same index after a leader change, so the write
	// did not happen. Retrying cannot duplicate it.
	ErrOverwritten = errors.New("node: write lost to a leader change")
	// ErrStaleSeq means the client has already sent a later request, so this
	// one's result is no longer kept. A client with one request in flight at a
	// time never sees it.
	ErrStaleSeq = errors.New("node: sequence number is older than the client's latest")
	// ErrTooLarge means the entry is bigger than MaxEntryData.
	ErrTooLarge = errors.New("node: entry too large")
	// ErrStopped means the node has shut down.
	ErrStopped = errors.New("node: stopped")
)

// NotLeaderError is the ErrNotLeader a client gets, with the node's best
// knowledge of who the leader is. Leader is zero when this node does not know.
type NotLeaderError struct{ Leader raft.ID }

func (e *NotLeaderError) Error() string {
	if e.Leader == 0 {
		return ErrNotLeader.Error()
	}
	return fmt.Sprintf("%s; leader is node %d", ErrNotLeader, e.Leader)
}

// Is makes errors.Is(err, ErrNotLeader) true for every NotLeaderError.
func (e *NotLeaderError) Is(target error) bool { return target == ErrNotLeader }
