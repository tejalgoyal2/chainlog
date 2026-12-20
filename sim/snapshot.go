package sim

import (
	"encoding/binary"

	"github.com/tejalgoyal2/chainlog/raft"
)

// chunkEntries is how many store entries one transfer message carries. It is
// small on purpose, so a transfer of a few dozen entries takes several round
// trips and the faults get a chance to land between them.
const chunkEntries = 4

// checkpoint is a snapshot point a node has chosen but not yet applied to its
// log. The log is compacted up to it once SnapshotEvery more entries have been
// applied, so a follower a little behind still gets entries and not a snapshot.
type checkpoint struct {
	index uint64
	meta  []byte
}

// metaOf encodes the client-visible state machine as snapshot meta: how many
// commands were applied and the digest chained over them. It plays the part the
// session table plays in the node.
func metaOf(cn int, cd raft.Hash) []byte {
	b := binary.BigEndian.AppendUint64(nil, uint64(cn))
	return append(b, cd[:]...)
}

func parseMeta(b []byte) (cn int, cd raft.Hash, ok bool) {
	if len(b) != 8+len(cd) {
		return 0, raft.Hash{}, false
	}
	copy(cd[:], b[8:])
	return int(binary.BigEndian.Uint64(b)), cd, true
}

// checkpoint compacts node i's log when a checkpoint is old enough and picks
// the next one. The store already holds every applied entry, and in the
// simulator it is durable the moment it is written, so the order a real node
// follows (store durable, then the snapshot recorded, then segments dropped)
// is one step here.
func (c *cluster) checkpoint(i int) {
	if c.cfg.SnapshotEvery == 0 || c.viol != nil {
		return
	}
	n := c.nodes[i]
	st := n.node.Status()
	if uint64(len(n.store)) != st.Applied {
		return // a snapshot transfer is in flight: the store is ahead of raft
	}
	every := uint64(c.cfg.SnapshotEvery)
	if n.ckpt != nil && st.Applied >= n.ckpt.index+every {
		x := n.ckpt.index
		if x > n.snap.Index {
			for k := n.snap.Index; k < x; k++ {
				if n.log[k].Hash != n.store[k].Hash || n.log[k].Term != n.store[k].Term {
					c.fail(InvSnapshotAgrees, "node %d is about to drop log index %d, which its store holds differently", n.id, k+1)
					return
				}
			}
			if c.chk.applied[x-1] != n.store[x-1].Hash {
				c.fail(InvSnapshotAgrees, "node %d snapshot at %d is not the committed entry", n.id, x)
				return
			}
			if err := n.node.Compact(x, n.ckpt.meta); err != nil {
				c.fail(InvHostContract, "node %d: %v", n.id, err)
				return
			}
			n.snap = raft.Snapshot{Index: x, Term: n.store[x-1].Term, Hash: n.store[x-1].Hash, Meta: n.ckpt.meta}
			c.stats.Snapshots++
			c.tr.printf(c.now, "snapshot n%d index=%d", n.id, x)
		}
		n.ckpt = nil
	}
	if n.ckpt == nil && st.Applied-n.snap.Index >= every {
		n.ckpt = &checkpoint{index: st.Applied, meta: metaOf(n.cn, n.cd)}
	}
}

// adopt records a snapshot raft installed from a leader: the log after the
// store's entries is gone and the snapshot becomes the new start. The store
// must already hold the snapshot's entries.
func (c *cluster) adopt(i int, s raft.Snapshot) {
	n := c.nodes[i]
	if uint64(len(n.store)) < s.Index {
		c.fail(InvHostContract, "node %d adopted a snapshot at %d with only %d entries in its store", n.id, s.Index, len(n.store))
		return
	}
	e := n.store[s.Index-1]
	if e.Hash != s.Hash || e.Term != s.Term {
		c.fail(InvSnapshotAgrees, "node %d adopted a snapshot at %d that is not the entry in its store", n.id, s.Index)
		return
	}
	if c.chk.applied[s.Index-1] != s.Hash {
		c.fail(InvSnapshotAgrees, "node %d adopted a snapshot at %d that is not the committed entry", n.id, s.Index)
		return
	}
	if uint64(len(n.store)) == s.Index {
		if cn, cd, ok := parseMeta(s.Meta); !ok || cn != n.cn || cd != n.cd {
			c.fail(InvSnapshotMeta, "node %d: snapshot at %d describes a different state than the entries it fetched produced", n.id, s.Index)
			return
		}
	}
	n.snap = s
	n.log = append([]raft.Entry(nil), n.store[:s.Index]...)
	n.ckpt = nil
	n.installing = false
	c.stats.Installs++
	c.tr.printf(c.now, "install n%d index=%d", n.id, s.Index)
	c.failV(c.chk.observeAppend(i, c.diskLogs(), 1))
}

// requestChunk asks the sender of a snapshot for the next entries node i's
// store lacks. Transfers are pulled: a lost request or chunk is repaired by the
// next MsgSnap the leader sends, a heartbeat later.
func (c *cluster) requestChunk(i int, m raft.Message) {
	n := c.nodes[i]
	src := int(m.From) - 1
	lo := uint64(len(n.store)) + 1
	for _, d := range c.route(i, src, "fetch from="+itoa(int(lo))+" "+m.String()) {
		c.push(event{at: c.now + d, kind: evFetch, node: src, from: i, lo: lo, msg: m, epoch: n.epoch})
	}
}

// onFetch runs when a request reaches the node that sent the snapshot. It
// answers from its store, which holds every entry it has applied and so every
// entry of the snapshot.
func (c *cluster) onFetch(ev *event) {
	src := c.nodes[ev.node]
	if !src.up {
		c.stats.DroppedNodeDown++
		return
	}
	hi := min(ev.msg.Snap.Index, ev.lo+chunkEntries-1)
	if ev.lo > hi || uint64(len(src.store)) < hi {
		return
	}
	chunk := append([]raft.Entry(nil), src.store[ev.lo-1:hi]...)
	for _, d := range c.route(ev.node, ev.from, "chunk from="+itoa(int(ev.lo))+" to="+itoa(int(hi))) {
		c.push(event{at: c.now + d, kind: evChunk, node: ev.from, epoch: ev.epoch, msg: ev.msg, chunk: chunk})
	}
}

// onChunk appends the entries of a chunk to the store of the node installing.
// A chunk that does not start where the store ends is a stale or reordered copy
// and is dropped. One that starts there must chain from the store's last entry:
// the sender's store is committed history, so a break is a bug, not a fault to
// retry.
func (c *cluster) onChunk(ev *event) {
	n := c.nodes[ev.node]
	if !n.up || n.epoch != ev.epoch {
		c.stats.DroppedNodeDown++
		return
	}
	progressed := false
	for _, e := range ev.chunk {
		have := uint64(len(n.store))
		if e.Index <= have {
			if n.store[e.Index-1].Hash != e.Hash {
				c.fail(InvSnapshotChain, "node %d fetched index %d, which differs from the entry in its store", n.id, e.Index)
				return
			}
			continue
		}
		if e.Index != have+1 {
			break // a gap: an older request's answer arrived late
		}
		var prev raft.Hash
		if have > 0 {
			prev = n.store[have-1].Hash
		}
		if bad := raft.VerifyFrom(prev, e.Index, []raft.Entry{e}); bad != nil {
			c.fail(InvSnapshotChain, "node %d refused a chunk from node %d: %v", n.id, ev.msg.From, bad)
			return
		}
		c.smAppend(ev.node, e, false)
		progressed = true
		c.stats.Chunks++
	}
	if !progressed || c.viol != nil {
		return
	}
	n.installing = true
	c.tr.printf(c.now, "chunk n%d store=%d of %d", n.id, len(n.store), ev.msg.Snap.Index)
	if uint64(len(n.store)) >= ev.msg.Snap.Index {
		// The raft node hears of the snapshot a moment later, so a crash can
		// land between the last chunk and the install.
		c.push(event{at: c.now + Time(c.chaosRng.Range(1, 6)), kind: evInstall, node: ev.node, epoch: n.epoch, msg: ev.msg})
	} else {
		c.requestChunk(ev.node, ev.msg)
	}
	c.maybeCrashSoon(ev.node, c.crashOnChunkPM, 8, 0)
}

// onInstall hands the snapshot to the raft node once the store holds its
// entries, after checking that the entries end in the snapshot's hash.
func (c *cluster) onInstall(ev *event) {
	n := c.nodes[ev.node]
	if !n.up || n.epoch != ev.epoch {
		return
	}
	s := ev.msg.Snap
	if uint64(len(n.store)) < s.Index || n.store[s.Index-1].Hash != s.Hash {
		c.fail(InvSnapshotChain, "node %d: the entries it fetched do not end in the snapshot's hash at %d", n.id, s.Index)
		return
	}
	n.node.Step(ev.msg)
	c.settle(ev.node)
}

// checkStores verifies every node's store end to end, and that each snapshot
// names the entry the cluster committed at its index.
func (c *cluster) checkStores() *Violation {
	for _, n := range c.nodes {
		if bad := raft.Verify(n.store); bad != nil {
			return viol(InvStoreChain, "node %d store: %v", n.id, bad)
		}
		if n.snap.Index > 0 {
			if n.snap.Index > uint64(len(n.store)) {
				return viol(InvSnapshotAgrees, "node %d snapshot at %d is past its store (%d)", n.id, n.snap.Index, len(n.store))
			}
			if n.snap.Index > uint64(len(c.chk.applied)) || c.chk.applied[n.snap.Index-1] != n.snap.Hash {
				return viol(InvSnapshotAgrees, "node %d snapshot at %d is not the committed entry", n.id, n.snap.Index)
			}
		}
	}
	return nil
}
