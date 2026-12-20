package node

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/tejalgoyal2/chainlog/raft"
	"github.com/tejalgoyal2/chainlog/store"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

const wait = 10 * time.Second

// memNet delivers messages between in-process nodes. Delivery is best effort
// like the real transport: a full inbox drops the message. A blocked node
// neither sends nor receives.
type memNet struct {
	mu      sync.Mutex
	nodes   map[raft.ID]*Node
	blocked map[raft.ID]bool
}

// Fetch implements Fetcher by reading the sender's store in small batches, so a
// transfer takes several round trips. A blocked node cannot be fetched from.
func (mn *memNet) Fetch(ctx context.Context, from raft.ID, lo, hi uint64, fn func([]raft.Entry) error) error {
	for lo <= hi {
		mn.mu.Lock()
		src, down := mn.nodes[from], mn.blocked[from]
		mn.mu.Unlock()
		if src == nil || down {
			return errors.New("memnet: source unreachable")
		}
		ents, err := src.Entries(ctx, lo, int(min(5, hi-lo+1)))
		if err != nil {
			return err
		}
		if len(ents) == 0 {
			return errors.New("memnet: source has no more entries")
		}
		if err := fn(ents); err != nil {
			return err
		}
		lo += uint64(len(ents))
	}
	return nil
}

type memEnd struct {
	net  *memNet
	self raft.ID
}

func (e memEnd) Send(m raft.Message) {
	e.net.mu.Lock()
	dst := e.net.nodes[m.To]
	drop := e.net.blocked[e.self] || e.net.blocked[m.To]
	e.net.mu.Unlock()
	if dst == nil || drop {
		return
	}
	select {
	case dst.inbox <- m:
	default:
	}
}

func (mn *memNet) isBlocked(id raft.ID) bool {
	mn.mu.Lock()
	defer mn.mu.Unlock()
	return mn.blocked[id]
}

func (mn *memNet) block(id raft.ID, b bool) {
	mn.mu.Lock()
	mn.blocked[id] = b
	mn.mu.Unlock()
}

type testNode struct {
	n      *Node
	store  *MemStorage
	cancel context.CancelFunc
	done   chan error
}

type testCluster struct {
	t         *testing.T
	net       *memNet
	ids       []raft.ID
	nodes     map[raft.ID]*testNode
	audits    map[raft.ID]*store.Mem // survives a restart, like the disk would
	snapEvery uint64
}

func newCluster(t *testing.T, size int) *testCluster { return newClusterWith(t, size, 0) }

// newClusterWith makes every node compact once snapEvery entries are applied
// past its last snapshot.
func newClusterWith(t *testing.T, size int, snapEvery uint64) *testCluster {
	c := &testCluster{t: t, net: &memNet{nodes: map[raft.ID]*Node{}, blocked: map[raft.ID]bool{}}, nodes: map[raft.ID]*testNode{},
		audits: map[raft.ID]*store.Mem{}, snapEvery: snapEvery}
	for i := 1; i <= size; i++ {
		c.ids = append(c.ids, raft.ID(i))
	}
	for _, id := range c.ids {
		c.start(id, &MemStorage{})
	}
	t.Cleanup(func() {
		for _, id := range c.ids {
			c.stop(id)
		}
	})
	return c
}

func (c *testCluster) start(id raft.ID, store *MemStorage) {
	if c.audits[id] == nil {
		c.audits[id] = storeMem()
	}
	n, err := New(Config{
		ID: id, Peers: c.ids,
		TickInterval: 2 * time.Millisecond, ElectionTicks: 10, HeartbeatTicks: 2,
		Storage: store, Restored: store.Restored(), Transport: memEnd{c.net, id},
		Audit: c.audits[id], SnapshotEvery: c.snapEvery, Fetcher: c.net,
	})
	if err != nil {
		c.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	tn := &testNode{n: n, store: store, cancel: cancel, done: make(chan error, 1)}
	go func() { tn.done <- n.Run(ctx) }()
	c.net.mu.Lock()
	c.net.nodes[id] = n
	c.net.mu.Unlock()
	c.nodes[id] = tn
}

func (c *testCluster) stop(id raft.ID) {
	tn := c.nodes[id]
	if tn == nil {
		return
	}
	tn.cancel()
	if err := <-tn.done; err != nil {
		c.t.Errorf("node %d: %v", id, err)
	}
	c.nodes[id] = nil
}

// leader waits for exactly one reachable leader and returns it.
func (c *testCluster) leader() raft.ID {
	c.t.Helper()
	deadline := time.Now().Add(wait)
	for time.Now().Before(deadline) {
		for _, id := range c.ids {
			tn := c.nodes[id]
			if tn == nil || c.net.isBlocked(id) {
				continue
			}
			st, err := tn.n.Status(context.Background())
			if err == nil && st.State == raft.Leader {
				return id
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.t.Fatal("no leader elected")
	return 0
}

func ctxTimeout() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), wait)
}

func TestAppendReplicatesIdenticalChain(t *testing.T) {
	c := newCluster(t, 3)
	lead := c.leader()
	ctx, cancel := ctxTimeout()
	defer cancel()

	var last raft.Entry
	for i := 0; i < 50; i++ {
		e, err := c.nodes[lead].n.Append(ctx, []byte(fmt.Sprintf("event-%d", i)))
		if err != nil {
			t.Fatal(err)
		}
		if e.Index <= last.Index || (e.Index == last.Index+1 && e.PrevHash != last.Hash) {
			t.Fatalf("entry %d does not chain onto %d", e.Index, last.Index)
		}
		last = e
	}
	// Followers apply on the next heartbeat after the leader's commit index
	// moves; wait for all three to reach the last index.
	waitFor(t, "every node applies the last entry", func() bool {
		for _, id := range c.ids {
			st, err := c.nodes[id].n.Status(ctx)
			if err != nil || st.Length < last.Index || st.Head != last.Hash && st.Length == last.Index {
				return false
			}
		}
		return true
	})
	for _, id := range c.ids {
		v, err := c.nodes[id].n.Verify(ctx)
		if err != nil || v.Tampered != nil || v.Checked < last.Index {
			t.Fatalf("node %d verify = %+v, %v", id, v, err)
		}
	}
}

func TestAppendOnFollowerIsNotLeader(t *testing.T) {
	c := newCluster(t, 3)
	lead := c.leader()
	ctx, cancel := ctxTimeout()
	defer cancel()
	for _, id := range c.ids {
		if id == lead {
			continue
		}
		if _, err := c.nodes[id].n.Append(ctx, []byte("x")); !errors.Is(err, ErrNotLeader) {
			t.Fatalf("append on follower %d: %v, want ErrNotLeader", id, err)
		}
		if _, err := c.nodes[id].n.Read(ctx); !errors.Is(err, ErrNotLeader) {
			t.Fatalf("read on follower %d: %v, want ErrNotLeader", id, err)
		}
	}
}

// A leader cut off from the cluster accepts a write it cannot commit. The
// others elect a new leader and commit their own entry at the same index. When
// the old leader rejoins, its client must hear that the write was lost.
func TestAppendOverwrittenByNewLeader(t *testing.T) {
	c := newCluster(t, 3)
	old := c.leader()
	ctx, cancel := ctxTimeout()
	defer cancel()
	if _, err := c.nodes[old].n.Append(ctx, []byte("before")); err != nil {
		t.Fatal(err)
	}

	c.net.block(old, true)
	lost := make(chan error, 1)
	go func() {
		_, err := c.nodes[old].n.Append(ctx, []byte("doomed"))
		lost <- err
	}()
	// Let the doomed proposal land in the old leader's log before the others
	// elect a successor.
	waitFor(t, "doomed entry proposed", func() bool {
		st, err := c.nodes[old].n.Status(ctx)
		return err == nil && st.LastIndex >= 3
	})
	var next raft.ID
	waitFor(t, "new leader among the others", func() bool {
		for _, id := range c.ids {
			if id == old {
				continue
			}
			if st, err := c.nodes[id].n.Status(ctx); err == nil && st.State == raft.Leader {
				next = id
				return true
			}
		}
		return false
	})
	for i := 0; i < 3; i++ {
		if _, err := c.nodes[next].n.Append(ctx, []byte("after")); err != nil {
			t.Fatal(err)
		}
	}
	c.net.block(old, false)

	select {
	case err := <-lost:
		if !errors.Is(err, ErrOverwritten) {
			t.Fatalf("doomed append returned %v, want ErrOverwritten", err)
		}
	case <-time.After(wait):
		t.Fatal("old leader's client never heard the outcome")
	}
}

func TestRestartedNodeCatchesUp(t *testing.T) {
	c := newCluster(t, 3)
	lead := c.leader()
	var victim raft.ID
	for _, id := range c.ids {
		if id != lead {
			victim = id
		}
	}
	ctx, cancel := ctxTimeout()
	defer cancel()
	store := c.nodes[victim].store
	c.stop(victim)

	var last raft.Entry
	for i := 0; i < 20; i++ {
		e, err := c.nodes[lead].n.Append(ctx, []byte(fmt.Sprintf("while-down-%d", i)))
		if err != nil {
			t.Fatal(err)
		}
		last = e
	}
	c.start(victim, store)
	waitFor(t, "restarted node catches up", func() bool {
		st, err := c.nodes[victim].n.Status(ctx)
		return err == nil && st.Length >= last.Index
	})
	st, _ := c.nodes[victim].n.Status(ctx)
	if v, err := c.nodes[victim].n.Verify(ctx); err != nil || v.Tampered != nil {
		t.Fatalf("verify after catch-up: %+v %v (status %+v)", v, err, st)
	}
}

func TestStoppedNodeRejectsClients(t *testing.T) {
	c := newCluster(t, 1)
	c.leader()
	n := c.nodes[1].n
	c.stop(1)
	ctx, cancel := ctxTimeout()
	defer cancel()
	if _, err := n.Append(ctx, []byte("x")); !errors.Is(err, ErrStopped) {
		t.Fatalf("append after stop: %v", err)
	}
	if err := n.Step(ctx, raft.Message{}); !errors.Is(err, ErrStopped) {
		t.Fatalf("step after stop: %v", err)
	}
}

// Messages leave the node only after Save has returned.
func storeMem() *store.Mem { return store.NewMem() }

func TestSaveBeforeSend(t *testing.T) {
	var mu sync.Mutex
	saved := map[uint64]bool{} // entry index -> saved
	sendBeforeSave := ""
	store := &orderStorage{onSave: func(hs *raft.HardState, ents []raft.Entry) {
		mu.Lock()
		defer mu.Unlock()
		for _, e := range ents {
			saved[e.Index] = true
		}
	}}
	tr := funcTransport(func(m raft.Message) {
		mu.Lock()
		defer mu.Unlock()
		for _, e := range m.Entries {
			if !saved[e.Index] && sendBeforeSave == "" {
				sendBeforeSave = fmt.Sprintf("sent entry %d before it was saved", e.Index)
			}
		}
	})
	// A one-node cluster elects itself; a second, silent member keeps the
	// leader from committing so it must replicate (and thus send) entries.
	n, err := New(Config{
		ID: 1, Peers: []raft.ID{1, 2},
		TickInterval: time.Millisecond, ElectionTicks: 5, HeartbeatTicks: 1,
		Storage: store, Transport: tr,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- n.Run(ctx) }()
	// Grant node 1 the vote so it becomes leader, then propose.
	waitFor(t, "candidate", func() bool {
		st, err := n.Status(ctx)
		return err == nil && st.State == raft.Candidate
	})
	st, _ := n.Status(ctx)
	if err := n.Step(ctx, raft.Message{Type: raft.MsgVoteResp, From: 2, To: 1, Term: st.Term, Granted: true}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "leader", func() bool {
		st, err := n.Status(ctx)
		return err == nil && st.State == raft.Leader
	})
	pctx, pcancel := context.WithTimeout(ctx, 50*time.Millisecond)
	_, _ = n.Append(pctx, []byte("payload")) // never commits: node 2 is silent
	pcancel()
	cancel()
	<-done
	mu.Lock()
	defer mu.Unlock()
	if sendBeforeSave != "" {
		t.Fatal(sendBeforeSave)
	}
	if len(saved) == 0 {
		t.Fatal("nothing was saved")
	}
}

type orderStorage struct {
	onSave func(*raft.HardState, []raft.Entry)
}

func (o *orderStorage) Save(hs *raft.HardState, ents []raft.Entry) error {
	o.onSave(hs, ents)
	return nil
}
func (o *orderStorage) SaveSnapshot(raft.Snapshot) error { return nil }
func (o *orderStorage) Close() error                     { return nil }

type funcTransport func(raft.Message)

func (f funcTransport) Send(m raft.Message) { f(m) }

func TestAuditLogRefusesWhatDoesNotChain(t *testing.T) {
	a := auditLog{st: store.NewMem()}
	prev := raft.Hash{}
	for i := uint64(1); i <= 5; i++ {
		e := raft.NewEntry(prev, 1, i, []byte{byte(i)})
		if _, _, err := a.apply(e); err != nil {
			t.Fatal(err)
		}
		prev = e.Hash
	}
	if checked, bad, err := store.Verify(a.st, a.length()); err != nil || bad != nil || checked != 5 {
		t.Fatalf("clean log: %d %v %v", checked, bad, err)
	}
	if _, _, err := a.apply(raft.NewEntry(prev, 1, 9, []byte("gap"))); err == nil {
		t.Fatal("apply accepted a gap")
	}
	forged := raft.NewEntry(raft.Hash{7}, 1, 6, []byte("forged"))
	if _, _, err := a.apply(forged); err == nil {
		t.Fatal("apply accepted an entry that does not chain from the last one")
	}
	// An entry the store already holds is checked, not appended again.
	held, _ := a.st.Read(3, 1)
	if o, _, err := a.apply(held[0]); err != nil || o != ingested {
		t.Fatalf("re-delivering index 3: %v %v", o, err)
	}
	other := held[0]
	other.Hash[0] ^= 1
	if _, _, err := a.apply(other); err == nil {
		t.Fatal("a different entry at a held index was accepted")
	}
	if a.length() != 5 {
		t.Fatalf("length = %d", a.length())
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(wait)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", what)
}

// A read sees every write acknowledged before it, on the leader, and a
// follower names the leader.
func TestReadSeesAcknowledgedWrites(t *testing.T) {
	c := newCluster(t, 3)
	lead := c.leader()
	ctx, cancel := ctxTimeout()
	defer cancel()
	for i := 0; i < 20; i++ {
		e, err := c.nodes[lead].n.Append(ctx, []byte(fmt.Sprintf("event-%d", i)))
		if err != nil {
			t.Fatal(err)
		}
		r, err := c.nodes[lead].n.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if r.Length < e.Index || (r.Length == e.Index && r.Head != e.Hash) {
			t.Fatalf("read after append %d: length %d head %x, appended hash %x", e.Index, r.Length, r.Head, e.Hash)
		}
	}
	for _, id := range c.ids {
		if id == lead {
			continue
		}
		_, err := c.nodes[id].n.Read(ctx)
		var nl *NotLeaderError
		if !errors.As(err, &nl) || !errors.Is(err, ErrNotLeader) {
			t.Fatalf("read on follower %d: %v, want a NotLeaderError", id, err)
		}
		waitFor(t, "follower learns the leader", func() bool {
			_, err := c.nodes[id].n.Read(ctx)
			return errors.As(err, &nl) && nl.Leader == lead
		})
	}
}

// A leader cut off from its quorum must not answer a read, and when it learns
// it was deposed it must fail the read at once instead of leaving it to time
// out. The raft core drops such reads silently; failReads is the host's rule.
func TestReadFailsWhenLeaderIsDeposed(t *testing.T) {
	c := newCluster(t, 3)
	old := c.leader()
	ctx, cancel := ctxTimeout()
	defer cancel()
	if _, err := c.nodes[old].n.Append(ctx, []byte("before")); err != nil {
		t.Fatal(err)
	}

	c.net.block(old, true)
	type outcome struct {
		err error
		at  time.Time
	}
	res := make(chan outcome, 1)
	go func() {
		_, err := c.nodes[old].n.Read(ctx)
		res <- outcome{err, time.Now()}
	}()
	select {
	case o := <-res:
		t.Fatalf("a cut-off leader answered a read: %v", o.err)
	case <-time.After(200 * time.Millisecond): // many election timeouts
	}
	waitFor(t, "a new leader among the others", func() bool {
		for _, id := range c.ids {
			if id == old {
				continue
			}
			if st, err := c.nodes[id].n.Status(ctx); err == nil && st.State == raft.Leader {
				return true
			}
		}
		return false
	})
	// The old leader still believes it leads, so its read is still waiting.
	if st, err := c.nodes[old].n.Status(ctx); err != nil || st.State != raft.Leader {
		t.Fatalf("old leader state = %v, %v; the test needs it to still think it leads", st.State, err)
	}
	unblocked := time.Now()
	c.net.block(old, false)

	select {
	case o := <-res:
		if !errors.Is(o.err, ErrNotLeader) {
			t.Fatalf("read on the deposed leader returned %v, want ErrNotLeader", o.err)
		}
		if d := o.at.Sub(unblocked); d > time.Second {
			t.Fatalf("read failed %v after the partition healed, want it failed as soon as the leader stepped down", d)
		}
	case <-time.After(wait):
		t.Fatal("the deposed leader never failed its read")
	}
}

// slowStorage counts Save calls and takes a fixed time for each, like a disk
// that fsyncs.
type slowStorage struct {
	MemStorage
	delay time.Duration
	mu    sync.Mutex
	saves int
}

func (s *slowStorage) Save(hs *raft.HardState, ents []raft.Entry) error {
	s.mu.Lock()
	s.saves++
	s.mu.Unlock()
	time.Sleep(s.delay)
	return s.MemStorage.Save(hs, ents)
}

// Appends that arrive while the loop is in a disk write are saved together:
// many clients cost far fewer writes than one write each.
func TestConcurrentAppendsShareDiskWrites(t *testing.T) {
	store := &slowStorage{delay: 5 * time.Millisecond}
	n, err := New(Config{
		ID: 1, Peers: []raft.ID{1},
		TickInterval: time.Millisecond, ElectionTicks: 5, HeartbeatTicks: 1,
		Storage: store, Transport: funcTransport(func(raft.Message) {}),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- n.Run(ctx) }()
	defer func() { cancel(); <-done }()
	waitFor(t, "leader", func() bool {
		st, err := n.Status(ctx)
		return err == nil && st.State == raft.Leader
	})

	store.mu.Lock()
	before := store.saves
	store.mu.Unlock()
	const clients = 200
	var wg sync.WaitGroup
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := n.Append(ctx, []byte(fmt.Sprintf("event-%d", i))); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	store.mu.Lock()
	saves := store.saves - before
	store.mu.Unlock()
	if saves > clients/4 {
		t.Fatalf("%d appends took %d disk writes, want at most %d", clients, saves, clients/4)
	}
	t.Logf("%d concurrent appends took %d disk writes", clients, saves)
}
