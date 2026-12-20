// Package node runs one raft.Node as a real process component.
//
// The raft core is a pure state machine; this package is the host that gives
// it time, messages and a disk. A single goroutine, started by Run, owns the
// raft.Node and the state machine, so neither needs a lock. Everything else
// reaches that goroutine through channels: ticks from a real ticker, inbound
// peer messages from Step, and client work from Append, Read, Status and
// Verify, which run as closures inside the loop.
//
// After every batch of inputs the loop obeys the Ready contract in order:
// save HardState and entries and wait for the disk, send messages, apply
// committed entries, answer the clients waiting on them.
package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"sync"
	"time"

	"github.com/tejalgoyal2/chainlog/raft"
	"github.com/tejalgoyal2/chainlog/store"
)

// Transport carries Raft messages to peers. Send must not block and may drop
// the message: Raft recovers from loss by retransmitting, and a blocking Send
// would stall the loop that owns the node.
type Transport interface {
	Send(m raft.Message)
}

// Fetcher reads entries from another node's audit store, which is how a node
// that needs a snapshot gets the entries it is missing.
type Fetcher interface {
	// Fetch calls fn with consecutive batches of the entries from index lo
	// through hi, read from node `from`, and returns once it has delivered them
	// all, fn has returned an error, or ctx has ended.
	Fetch(ctx context.Context, from raft.ID, lo, hi uint64, fn func([]raft.Entry) error) error
}

// Config configures a Node.
type Config struct {
	ID    raft.ID
	Peers []raft.ID // every member, including ID

	// TickInterval is the wall-clock length of one raft tick. Election and
	// heartbeat timeouts are counted in ticks.
	TickInterval   time.Duration
	ElectionTicks  int
	HeartbeatTicks int
	// PreVote and CheckQuorum are the raft.Config options of the same names.
	PreVote     bool
	CheckQuorum bool

	Storage   Storage
	Restored  raft.Restored // state loaded from Storage at startup
	Transport Transport
	Logger    *slog.Logger // nil discards logs

	// Audit is the store of applied entries. Nil means an empty in-memory one.
	// It must be the store the node's WAL was used with: see recover.
	Audit store.Store
	// SnapshotEvery compacts the Raft log and the WAL once this many entries
	// sit between the last snapshot and the applied index; the entries stay in
	// the audit store. Zero never compacts.
	SnapshotEvery uint64
	// Fetcher moves store entries from the leader when this node needs a
	// snapshot. It may be nil on a node that never falls that far behind, but
	// such a node cannot catch up from a leader that has compacted.
	Fetcher Fetcher
}

// inboxSize bounds queued peer messages. When it is full Step blocks its
// caller (a gRPC stream handler), which pushes back on that one peer's stream
// and never on the raft loop.
const inboxSize = 1024

// maxBatch caps how many queued peer messages and queries one pass handles
// before it runs Ready, so a flood of them cannot starve persistence and
// replication.
const maxBatch = 128

// maxProposals caps how many queued client proposals one pass takes before it
// runs Ready. That is the group-commit size: all of them share one Save and,
// per peer, one AppendEntries. It is also raft's MaxEntriesPerMsg, so a full
// batch fits in a single message.
const maxProposals = 256

// MaxEntryData is the largest entry payload Append accepts. With maxProposals
// entries per message it keeps one AppendEntries near 16 MiB at worst, under
// the limit the transport sets on peer streams.
const MaxEntryData = 64 << 10

// Node is the runtime around one raft.Node.
type Node struct {
	cfg Config
	log *slog.Logger
	rn  *raft.Node

	inbox     chan raft.Message
	proposals chan proposal
	queries   chan func()
	done      chan struct{} // closed when Run returns

	// Owned by the Run goroutine.
	sm       auditLog
	ckpt     *checkpoint // a snapshot point waiting for the log to move on
	fetching bool        // a snapshot transfer is running

	snapshots, installed, installErrors uint64

	fetchCtx    context.Context
	cancelFetch context.CancelFunc
	fetchWG     sync.WaitGroup

	waiters map[uint64]waiter       // proposed index -> client waiting for it
	reads   map[string]*pendingRead // ReadIndex context -> client Read waiting
	readSeq uint64
	state   raft.State
	leader  raft.ID
	term    uint64
}

// checkpoint is a snapshot point the node has chosen but not yet applied to its
// log. The log is compacted up to it once SnapshotEvery more entries have been
// applied, so a follower that is only a little behind still gets entries and not
// a snapshot.
type checkpoint struct {
	index uint64
	meta  []byte
}

// proposal is a client Append handed to the loop. res receives the result of
// the proposal: an immediate error, or the applied entry later.
type proposal struct {
	clientID, seq uint64 // the client session, zero for none
	data          []byte // the entry payload, header included
	res           chan<- appendResult
}

// waiter is a client Append waiting for its entry to be applied.
type waiter struct {
	term uint64
	res  chan<- appendResult
}

type appendResult struct {
	entry     raft.Entry
	duplicate bool // entry is the request's first appearance, not the one proposed now
	err       error
}

// New builds a node. It does not start it; call Run.
func New(cfg Config) (*Node, error) {
	if cfg.Storage == nil || cfg.Transport == nil {
		return nil, errors.New("node: Storage and Transport are required")
	}
	if cfg.TickInterval <= 0 {
		return nil, errors.New("node: TickInterval must be positive")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	if cfg.Audit == nil {
		cfg.Audit = store.NewMem()
	}
	sm := auditLog{st: cfg.Audit}
	if err := sm.rebuild(); err != nil {
		return nil, err
	}
	restored, rewrite, err := recoverState(cfg.Restored, &sm)
	if err != nil {
		return nil, err
	}
	if rewrite != nil {
		cfg.Logger.Warn("the log does not reach the audit store: the store's last entry becomes the snapshot",
			"index", rewrite.Index)
		if err := cfg.Storage.SaveSnapshot(*rewrite); err != nil {
			return nil, err
		}
	}
	rn, err := raft.New(raft.Config{
		ID:               cfg.ID,
		Peers:            cfg.Peers,
		ElectionTick:     cfg.ElectionTicks,
		HeartbeatTick:    cfg.HeartbeatTicks,
		MaxEntriesPerMsg: maxProposals,
		PreVote:          cfg.PreVote,
		CheckQuorum:      cfg.CheckQuorum,
		// Election timeouts only need to differ between nodes. The loop
		// goroutine is the sole user of this source, so it needs no lock.
		Rand: rand.New(rand.NewSource(time.Now().UnixNano() ^ int64(cfg.ID)<<32)),
	}, restored)
	if err != nil {
		return nil, err
	}
	return &Node{
		sm:        sm,
		cfg:       cfg,
		log:       cfg.Logger.With("node", uint64(cfg.ID)),
		rn:        rn,
		inbox:     make(chan raft.Message, inboxSize),
		proposals: make(chan proposal, maxProposals),
		queries:   make(chan func()),
		done:      make(chan struct{}),
		waiters:   make(map[uint64]waiter),
		reads:     make(map[string]*pendingRead),
	}, nil
}

// Step hands an inbound peer message to the node. It returns when the message
// is queued, the context ends, or the node has stopped.
func (n *Node) Step(ctx context.Context, m raft.Message) error {
	select {
	case <-n.done:
		return ErrStopped // checked first: a stopped node's inbox still has room
	default:
	}
	select {
	case n.inbox <- m:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-n.done:
		return ErrStopped
	}
}

// Done is closed once Run has returned.
func (n *Node) Done() <-chan struct{} { return n.done }

// Run drives the node until ctx is cancelled or the node hits a fatal error
// (a failed Save, or an applied entry out of order). Cancellation returns nil.
// It closes the Storage before returning.
func (n *Node) Run(ctx context.Context) (err error) {
	n.fetchCtx, n.cancelFetch = context.WithCancel(ctx)
	defer func() {
		n.cancelFetch()
		close(n.done)
		n.fetchWG.Wait() // snapshot transfers end with the node
		if cerr := n.cfg.Storage.Close(); err == nil {
			err = cerr
		}
		if cerr := n.sm.st.Close(); err == nil {
			err = cerr
		}
	}()
	ticker := time.NewTicker(n.cfg.TickInterval)
	defer ticker.Stop()

	// A restarted node replays its committed log into the state machine, and
	// a fresh one has nothing pending; either way, drain first.
	if err := n.ready(); err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			n.rn.Tick()
		case m := <-n.inbox:
			n.step(m)
		case p := <-n.proposals:
			n.propose(p)
		case f := <-n.queries:
			f()
		}
		n.drainInputs()
		if err := n.ready(); err != nil {
			n.log.Error("node stopping", "err", err)
			return err
		}
	}
}

// drainInputs handles whatever is already queued, so one disk write and one
// round of messages covers many requests. Proposals come first and have their
// own cap: with the inbox full of acknowledgements they would otherwise be
// held back, and a batch is only as large as the proposals taken here.
func (n *Node) drainInputs() {
	for i := 0; i < maxProposals; i++ {
		select {
		case p := <-n.proposals:
			n.propose(p)
			continue
		default:
		}
		break
	}
	for i := 0; i < maxBatch; i++ {
		select {
		case m := <-n.inbox:
			n.step(m)
		case f := <-n.queries:
			f()
		default:
			return
		}
	}
}

// propose hands one client entry to raft and parks the client until the entry
// is applied. Raft only logs it; nothing is sent until the next Ready.
func (n *Node) propose(p proposal) {
	// A retry of a request that is already applied is answered from the
	// session table and never reaches the log. Only a retry that races its
	// original, which has not been applied yet, gets proposed again; apply
	// then marks it.
	if o, orig, ok := n.sm.replay(p.clientID, p.seq); ok {
		p.res <- sessionResult(o, orig)
		return
	}
	idx, term, err := n.rn.Propose(p.data)
	if err != nil {
		if err == raft.ErrNotLeader {
			err = n.notLeader()
		}
		p.res <- appendResult{err: err}
		return
	}
	n.waiters[idx] = waiter{term: term, res: p.res}
}

// ready runs the Ready contract until the node has nothing left to say.
func (n *Node) ready() error {
	for n.rn.HasReady() {
		rd := n.rn.Ready()

		// 1. Durable before anything leaves the node: a vote or an entry we
		// acknowledge must survive a crash right after the send. A snapshot
		// goes first: the entries after it only make sense once the log is
		// known to start there.
		if rd.Snapshot != nil {
			if err := n.adopted(*rd.Snapshot); err != nil {
				return err
			}
		}
		if rd.HardState != nil || len(rd.Entries) > 0 {
			if err := n.cfg.Storage.Save(rd.HardState, rd.Entries); err != nil {
				return fmt.Errorf("node: save: %w", err)
			}
		}
		// 2. Send.
		for _, m := range rd.Messages {
			n.cfg.Transport.Send(m)
		}
		// 3 and 4. Apply, then answer the clients waiting on each entry.
		for _, e := range rd.CommittedEntries {
			o, orig, err := n.sm.apply(e)
			if err != nil {
				return err
			}
			n.resolve(e, o, orig)
		}
		if err := n.sm.st.Flush(); err != nil {
			return fmt.Errorf("node: audit store: %w", err)
		}
		if err := n.maybeCompact(); err != nil {
			return err
		}
		// 5. Reads whose leadership check passed wait for the apply above, then
		// answer. Anything still waiting from a leadership that has ended fails.
		n.releaseReads(rd.ReadStates)
	}
	n.serveReads()
	n.failReads()
	n.logRole()
	return nil
}

// resolve answers the client waiting on e's index, if any. The entry at that
// index being from another term means a new leader overwrote ours. o and orig
// are what applying e meant: a duplicate answers with the original entry.
func (n *Node) resolve(e raft.Entry, o outcome, orig raft.Entry) {
	w, ok := n.waiters[e.Index]
	if !ok {
		return
	}
	delete(n.waiters, e.Index)
	if e.Term != w.term {
		w.res <- appendResult{err: ErrOverwritten}
		return
	}
	if o == ingested {
		w.res <- appendResult{err: n.notLeader()} // applied by a snapshot transfer: the outcome was not kept
		return
	}
	if o == fresh {
		w.res <- appendResult{entry: e}
		return
	}
	w.res <- sessionResult(o, orig)
}

// sessionResult is the answer for a request the session table has seen before.
func sessionResult(o outcome, orig raft.Entry) appendResult {
	if o == duplicate {
		return appendResult{entry: orig, duplicate: true}
	}
	return appendResult{err: ErrStaleSeq}
}

// logRole logs term and leadership changes.
func (n *Node) logRole() {
	st := n.rn.Status()
	if st.State == n.state && st.Leader == n.leader && st.Term == n.term {
		return
	}
	n.state, n.leader, n.term = st.State, st.Leader, st.Term
	n.log.Info("role", "state", st.State.String(), "term", st.Term, "leader", uint64(st.Leader))
}

// ask runs f inside the node's goroutine and returns its result.
func ask[T any](ctx context.Context, n *Node, f func() (T, error)) (T, error) {
	type reply struct {
		v   T
		err error
	}
	ch := make(chan reply, 1)
	q := func() {
		v, err := f()
		ch <- reply{v, err}
	}
	var zero T
	select {
	case n.queries <- q:
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-n.done:
		return zero, ErrStopped
	}
	select {
	case r := <-ch:
		return r.v, r.err
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-n.done:
		return zero, ErrStopped
	}
}
