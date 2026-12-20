package node

import (
	"sync"

	"github.com/tejalgoyal2/chainlog/raft"
)

// Storage is the durable side of a node. Save must not return until the
// HardState (when non-nil) and the entries are on stable storage: the node
// sends messages only after Save returns, and a vote or an acknowledged log
// suffix that is lost in a crash breaks Raft's safety.
//
// Entries follow raft.Ready.Entries: truncate the stored log to
// ents[0].Index-1, then append ents. Close releases the underlying files.
type Storage interface {
	Save(hs *raft.HardState, ents []raft.Entry) error
	Close() error
}

// MemStorage keeps everything in memory. It is for tests and for running a
// node without a data directory; a restart of the process loses the log, which
// is only safe for a cluster where that node is never needed for a quorum.
// Restart a node within one process by passing Restored to a new node.
type MemStorage struct {
	mu   sync.Mutex
	hs   raft.HardState
	ents []raft.Entry
}

// Save implements Storage.
func (m *MemStorage) Save(hs *raft.HardState, ents []raft.Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if hs != nil {
		m.hs = *hs
	}
	if len(ents) > 0 {
		m.ents = append(m.ents[:ents[0].Index-1], ents...)
	}
	return nil
}

// Close implements Storage.
func (m *MemStorage) Close() error { return nil }

// Restored returns a copy of the saved state in the form raft.New expects.
func (m *MemStorage) Restored() raft.Restored {
	m.mu.Lock()
	defer m.mu.Unlock()
	return raft.Restored{HardState: m.hs, Entries: append([]raft.Entry(nil), m.ents...)}
}
