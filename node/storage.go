package node

import (
	"fmt"
	"sync"

	"github.com/tejalgoyal2/chainlog/raft"
)

// Storage is the durable side of a node. Save must not return until the
// HardState (when non-nil) and the entries are on stable storage: the node
// sends messages only after Save returns, and a vote or an acknowledged log
// suffix that is lost in a crash breaks Raft's safety.
//
// Entries follow raft.Ready.Entries: truncate the stored log to
// ents[0].Index-1, then append ents. SaveSnapshot records that the log starts
// after the snapshot's index, with the entries up to it held by the audit
// store, and may then discard what it no longer needs. Close releases the
// underlying files.
type Storage interface {
	Save(hs *raft.HardState, ents []raft.Entry) error
	SaveSnapshot(s raft.Snapshot) error
	Close() error
}

// MemStorage keeps everything in memory. It is for tests and for running a
// node without a data directory; a restart of the process loses the log, which
// is only safe for a cluster where that node is never needed for a quorum.
// Restart a node within one process by passing Restored to a new node.
type MemStorage struct {
	mu   sync.Mutex
	hs   raft.HardState
	snap raft.Snapshot
	ents []raft.Entry // the log after the snapshot
}

// Save implements Storage.
func (m *MemStorage) Save(hs *raft.HardState, ents []raft.Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if hs != nil {
		m.hs = *hs
	}
	if len(ents) > 0 {
		m.ents = append(m.ents[:ents[0].Index-1-m.snap.Index], ents...)
	}
	return nil
}

// SaveSnapshot implements Storage, with the semantics the WAL gives it: the log
// is cut to what follows the snapshot, or emptied if it does not contain the
// snapshot's last entry.
func (m *MemStorage) SaveSnapshot(s raft.Snapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s.Index < m.snap.Index {
		return fmt.Errorf("node: snapshot at %d is below the one at %d", s.Index, m.snap.Index)
	}
	if s.Index == m.snap.Index {
		return nil
	}
	if at := s.Index - m.snap.Index; at >= 1 && at <= uint64(len(m.ents)) && m.ents[at-1].Hash == s.Hash {
		m.ents = append([]raft.Entry(nil), m.ents[at:]...)
	} else {
		m.ents = nil
	}
	m.snap = s
	return nil
}

// Close implements Storage.
func (m *MemStorage) Close() error { return nil }

// Restored returns a copy of the saved state in the form raft.New expects.
func (m *MemStorage) Restored() raft.Restored {
	m.mu.Lock()
	defer m.mu.Unlock()
	return raft.Restored{HardState: m.hs, Snapshot: m.snap, Entries: append([]raft.Entry(nil), m.ents...)}
}
