package node

import "errors"

// Errors returned to clients. All three are safe to retry on another node or
// later, with the caveat on ErrOverwritten.
var (
	// ErrNotLeader means this node cannot serve the request. Try another node.
	ErrNotLeader = errors.New("node: not the leader")
	// ErrOverwritten means the entry this node proposed was replaced by a
	// different entry at the same index after a leader change, so the write
	// did not happen. Retrying cannot duplicate it.
	ErrOverwritten = errors.New("node: write lost to a leader change")
	// ErrStopped means the node has shut down.
	ErrStopped = errors.New("node: stopped")
)
