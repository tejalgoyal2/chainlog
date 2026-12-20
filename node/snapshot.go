package node

import (
	"fmt"

	"github.com/tejalgoyal2/chainlog/raft"
)

// recoverState decides where a restarted node resumes, from what its WAL
// restored and what its audit store holds. The store is the state machine, so
// the node resumes applied through its last entry.
//
// Usually the log after the snapshot reaches the store's last entry, and the node
// restarts on that log. A crash in the middle of a snapshot transfer leaves the
// store ahead of the log: the entries it fetched are committed, so its last
// entry becomes the snapshot and the log after it is empty. rewrite is that
// snapshot, which the caller must record in the WAL before the node starts. A
// store shorter than the WAL's snapshot, or one that disagrees with it, cannot
// come from a crash and is refused.
func recoverState(rs raft.Restored, sm *auditLog) (out raft.Restored, rewrite *raft.Snapshot, err error) {
	have := sm.length()
	snap := rs.Snapshot
	if have < snap.Index {
		return rs, nil, fmt.Errorf("node: the audit store holds %d entries, fewer than the snapshot at %d: it was lost or replaced", have, snap.Index)
	}
	if snap.Index > 0 {
		e, err := sm.st.Read(snap.Index, 1)
		if err != nil {
			return rs, nil, err
		}
		if len(e) != 1 || e[0].Hash != snap.Hash || e[0].Term != snap.Term {
			return rs, nil, fmt.Errorf("node: the snapshot at %d is not the entry the audit store holds there", snap.Index)
		}
	}
	covered := have == snap.Index
	if !covered && have-snap.Index <= uint64(len(rs.Entries)) {
		covered = rs.Entries[have-snap.Index-1].Hash == sm.head()
	}
	if covered {
		rs.Applied = have
		return rs, nil, nil
	}
	last, err := sm.st.Read(have, 1)
	if err != nil || len(last) != 1 {
		return rs, nil, fmt.Errorf("node: reading the audit store's last entry: %v", err)
	}
	s := raft.Snapshot{Index: have, Term: last[0].Term, Hash: last[0].Hash, Meta: sm.encodeSessions()}
	rs.Snapshot, rs.Entries, rs.Applied = s, nil, have
	return rs, &s, nil
}

// maybeCompact compacts the Raft log and the WAL when a checkpoint is old
// enough, and picks the next checkpoint. It runs after every batch of applied
// entries. The order is the point: the store is made durable up to the snapshot
// first, so that when the WAL records the snapshot and deletes the segments
// below it, every entry it dropped is already safe in the store.
func (n *Node) maybeCompact() error {
	every := n.cfg.SnapshotEvery
	if every == 0 {
		return nil
	}
	st := n.rn.Status()
	if n.sm.length() != st.Applied {
		return nil // a snapshot transfer is running: the store is ahead of raft
	}
	if n.ckpt != nil && st.Applied >= n.ckpt.index+every {
		x := n.ckpt.index
		if x > st.SnapshotIndex {
			if err := n.sm.st.Sync(); err != nil {
				return fmt.Errorf("node: syncing the audit store: %w", err)
			}
			e, err := n.sm.st.Read(x, 1)
			if err != nil || len(e) != 1 {
				return fmt.Errorf("node: reading entry %d for a snapshot: %v", x, err)
			}
			if err := n.rn.Compact(x, n.ckpt.meta); err != nil {
				return err
			}
			s := raft.Snapshot{Index: x, Term: e[0].Term, Hash: e[0].Hash, Meta: n.ckpt.meta}
			if err := n.cfg.Storage.SaveSnapshot(s); err != nil {
				return fmt.Errorf("node: save snapshot: %w", err)
			}
			n.snapshots++
			n.log.Info("snapshot", "index", x, "applied", st.Applied)
		}
		n.ckpt = nil
	}
	if n.ckpt == nil && st.Applied-st.SnapshotIndex >= every {
		n.ckpt = &checkpoint{index: st.Applied, meta: n.sm.encodeSessions()}
	}
	return nil
}

// step hands one inbound message to raft. A snapshot is held back until the
// store has its entries: the raft node checks the log, and the host is the one
// that knows the entries are here and chain.
func (n *Node) step(m raft.Message) {
	if m.Type == raft.MsgSnap && n.sm.length() < m.Snap.Index {
		n.offerSnapshot(m)
		return
	}
	n.rn.Step(m)
}

// offerSnapshot starts fetching the entries a snapshot stands for from the node
// that sent it. One transfer runs at a time; the leader repeats the snapshot
// with every heartbeat, so a failed transfer or one that is dropped here starts
// again from wherever the store has got to.
func (n *Node) offerSnapshot(m raft.Message) {
	if n.fetching {
		return
	}
	if n.cfg.Fetcher == nil {
		n.log.Error("a leader sent a snapshot and this node has no way to fetch its entries", "leader", uint64(m.From))
		return
	}
	n.fetching = true
	lo := n.sm.length() + 1
	n.fetchWG.Add(1)
	go func() {
		defer n.fetchWG.Done()
		err := n.cfg.Fetcher.Fetch(n.fetchCtx, m.From, lo, m.Snap.Index, func(batch []raft.Entry) error {
			_, err := ask(n.fetchCtx, n, func() (struct{}, error) { return struct{}{}, n.ingest(batch) })
			return err
		})
		// Tell the loop the transfer is over, whatever became of it.
		_, _ = ask(n.fetchCtx, n, func() (struct{}, error) {
			n.fetching = false
			if err != nil {
				n.installErrors++
				n.log.Warn("snapshot transfer failed", "leader", uint64(m.From), "index", m.Snap.Index, "err", err)
				return struct{}{}, nil
			}
			n.finishInstall(m)
			return struct{}{}, nil
		})
	}()
}

// ingest appends fetched entries to the store. Entries the store already holds
// (a duplicate batch, or entries raft applied meanwhile) must be identical to
// what it holds; the first new one must continue the store's chain. A batch that
// does not is refused with an error and nothing is overwritten: the leader's
// store is committed history, so a break means one of the two stores is wrong,
// and that is for a person to look at, not for a retry to paper over.
func (n *Node) ingest(batch []raft.Entry) error {
	for _, e := range batch {
		if have := n.sm.length(); e.Index <= have {
			if _, _, err := n.sm.apply(e); err != nil {
				return err
			}
			continue
		}
		if e.Index != n.sm.length()+1 {
			return fmt.Errorf("node: fetched entry %d, the store ends at %d", e.Index, n.sm.length())
		}
		if _, _, err := n.sm.apply(e); err != nil {
			return fmt.Errorf("node: refusing fetched entries: %w", err)
		}
	}
	return n.sm.st.Flush()
}

// finishInstall tells raft the store now holds a snapshot's entries. It makes
// them durable first: the raft node answers the leader that it has them, and
// the WAL will record the snapshot.
func (n *Node) finishInstall(m raft.Message) {
	s := m.Snap
	if n.sm.length() < s.Index {
		n.installErrors++
		n.log.Warn("snapshot transfer ended short", "have", n.sm.length(), "want", s.Index)
		return
	}
	e, err := n.sm.st.Read(s.Index, 1)
	if err != nil || len(e) != 1 || e[0].Hash != s.Hash || e[0].Term != s.Term {
		n.installErrors++
		n.log.Error("the fetched entries do not end in the snapshot's hash: refusing the snapshot", "index", s.Index, "err", err)
		return
	}
	if err := n.sm.st.Sync(); err != nil {
		n.installErrors++
		n.log.Error("syncing the audit store", "err", err)
		return
	}
	n.rn.Step(m)
}

// adopted records a snapshot raft installed from a leader: the entries it
// stands for are in the store, so the WAL can start its log after it. Waiters
// for indexes at or below it cannot be answered from the entries, which raft
// never delivers, so they are told to retry; a session makes that safe.
func (n *Node) adopted(s raft.Snapshot) error {
	if n.sm.length() == s.Index && !n.sm.sessionsMatch(s.Meta) {
		return fmt.Errorf("node: the snapshot at %d describes a different session table than the entries fetched for it produced", s.Index)
	}
	if err := n.cfg.Storage.SaveSnapshot(s); err != nil {
		return fmt.Errorf("node: save snapshot: %w", err)
	}
	n.installed++
	n.ckpt = nil
	n.log.Info("snapshot installed", "index", s.Index)
	for idx, w := range n.waiters {
		if idx <= s.Index {
			delete(n.waiters, idx)
			w.res <- appendResult{err: n.notLeader()}
		}
	}
	return nil
}
