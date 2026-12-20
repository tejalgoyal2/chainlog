package main

import (
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"math/rand/v2"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/tejalgoyal2/chainlog/lincheck"
	"github.com/tejalgoyal2/chainlog/raft"
	"github.com/tejalgoyal2/chainlog/transport"
	"github.com/tejalgoyal2/chainlog/transport/pb"
)

// Tunables of the client side. The attempt timeout is longer than a normal
// election (300-600 ms) so a request that waits out one is not abandoned.
const (
	attemptTimeout = 2 * time.Second
	opTimeout      = 3 * time.Minute // an operation older than this is left pending
	payloadSize    = 128
)

// op is one logical client operation as the driver saw it.
type op struct {
	client int
	kind   lincheck.Kind
	cmd    uint64 // append: client<<40 | seq
	seq    uint64
	call   int64 // nanoseconds on the driver's monotonic clock
	ret    int64 // lincheck.Pending if the answer never came
	epoch  int   // quiet interval the operation ran in, see gate

	// append, acknowledged
	index uint64
	hash  raft.Hash
	dup   bool // the answer was the original of an earlier attempt

	// read
	length uint64
	head   raft.Hash
}

// stats are live counters for the progress line.
type stats struct{ appends, reads atomic.Int64 }

// clock is the one monotonic clock every timestamp comes from.
type clock struct{ t0 time.Time }

func (c clock) now() int64 { return int64(time.Since(c.t0)) }

// gate lets the driver find instants at which no client operation is in
// flight. Workers hold it for reading around each operation; the barrier takes
// it for writing, which waits for every operation in flight and holds new ones
// back. The history is cut at those instants (see check.go).
type gate struct {
	mu    sync.RWMutex
	epoch atomic.Int64
}

func (g *gate) enter() (epoch int) { g.mu.RLock(); return int(g.epoch.Load()) }
func (g *gate) leave()             { g.mu.RUnlock() }

// quiesce runs f while no operation is in flight, then starts the next epoch.
func (g *gate) quiesce(f func()) {
	g.mu.Lock()
	defer g.mu.Unlock()
	f()
	g.epoch.Add(1)
}

// worker is one closed-loop client: one operation at a time, each append with
// the next sequence number of its own client id.
type worker struct {
	idx      int // 0-based; the history's client number
	clientID uint64
	cl       *cluster
	clk      clock
	gate     *gate
	rng      *rand.Rand
	appendP  float64
	hint     int // node believed to lead, 0 if unknown
	seq      uint64
	ops      []op
	stats    *stats
	anomaly  []string // answers that must never happen
}

func randomClientID() uint64 {
	var b [8]byte
	if _, err := crand.Read(b[:]); err != nil {
		panic(err)
	}
	if id := binary.BigEndian.Uint64(b[:]); id != 0 {
		return id
	}
	return 1
}

// run loops until ctx is done. An operation that has started always finishes
// (or times out at opTimeout), so the history has no gaps.
func (w *worker) run(ctx context.Context) {
	for ctx.Err() == nil {
		epoch := w.gate.enter()
		if ctx.Err() != nil {
			w.gate.leave()
			return
		}
		var o op
		if w.rng.Float64() < w.appendP {
			o = w.doAppend(epoch)
		} else {
			o = w.doRead(epoch)
		}
		w.gate.leave()
		w.ops = append(w.ops, o)
		if o.ret != lincheck.Pending {
			if o.kind == lincheck.Append {
				w.stats.appends.Add(1)
			} else {
				w.stats.reads.Add(1)
			}
		}
	}
}

// pick returns the node to try next. Mostly the believed leader; sometimes any
// node, so a client does not stay glued to a dead one.
func (w *worker) pick(attempt int) *target {
	n := len(w.cl.nodes)
	if w.hint != 0 && attempt%4 != 3 {
		return w.cl.node(w.hint)
	}
	return w.cl.node(1 + w.rng.IntN(n))
}

// retryDelay is how long to wait before the next attempt after err.
func (w *worker) retryDelay() time.Duration {
	return 10*time.Millisecond + time.Duration(w.rng.IntN(40))*time.Millisecond
}

// follow updates the leader hint from an error's trailer.
func (w *worker) follow(err error, md metadata.MD) {
	if status.Code(err) == codes.FailedPrecondition {
		w.hint = 0
		if v := md.Get(transport.LeaderHeader); len(v) > 0 {
			if id, perr := strconv.Atoi(v[0]); perr == nil && id >= 1 && id <= len(w.cl.nodes) {
				w.hint = id
			}
		}
	}
}

func (w *worker) sleep(ctx context.Context) {
	t := time.NewTimer(w.retryDelay())
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}

// doAppend appends until it is acknowledged. Every attempt carries the same
// client id and sequence number, so an attempt that timed out but committed
// cannot be written twice. The operation is invoked at the first attempt,
// because any attempt may be the one that takes effect, and returns when the
// first acknowledgement arrives.
func (w *worker) doAppend(epoch int) op {
	w.seq++
	o := op{client: w.idx, kind: lincheck.Append, seq: w.seq, cmd: uint64(w.idx+1)<<40 | w.seq, epoch: epoch, ret: lincheck.Pending}
	data := make([]byte, payloadSize)
	binary.BigEndian.PutUint64(data, o.cmd)
	opCtx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	o.call = w.clk.now()
	for attempt := 0; opCtx.Err() == nil; attempt++ {
		n := w.pick(attempt)
		actx, acancel := context.WithTimeout(opCtx, attemptTimeout)
		var md metadata.MD
		r, err := n.client.Append(actx, &pb.AppendRequest{Data: data, ClientId: w.clientID, Seq: w.seq}, grpc.Trailer(&md))
		acancel()
		if err == nil {
			o.ret = w.clk.now()
			o.index, o.dup = r.Index, r.Duplicate
			copy(o.hash[:], r.Hash)
			w.hint = n.id
			return o
		}
		if status.Code(err) == codes.AlreadyExists {
			// Only an older sequence number than the client's latest gets
			// this, and this client sends one request at a time.
			w.anomaly = append(w.anomaly, "append seq "+strconv.FormatUint(w.seq, 10)+" refused as stale by node "+strconv.Itoa(n.id))
		}
		w.follow(err, md)
		w.sleep(opCtx)
	}
	return o
}

// doRead reads until a node answers. A refused or failed read has no effect,
// so the operation is invoked at its last attempt: the answer was produced
// after that attempt began, and earlier attempts do not widen the interval the
// checker has to place it in.
func (w *worker) doRead(epoch int) op {
	o := op{client: w.idx, kind: lincheck.Read, epoch: epoch, ret: lincheck.Pending}
	opCtx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	for attempt := 0; opCtx.Err() == nil; attempt++ {
		n := w.pick(attempt)
		actx, acancel := context.WithTimeout(opCtx, attemptTimeout)
		var md metadata.MD
		o.call = w.clk.now()
		r, err := n.client.Read(actx, &pb.ReadRequest{}, grpc.Trailer(&md))
		acancel()
		if err == nil && len(r.HeadHash) == len(o.head) {
			o.ret = w.clk.now()
			o.length = r.Length
			copy(o.head[:], r.HeadHash)
			w.hint = n.id
			return o
		}
		w.follow(err, md)
		w.sleep(opCtx)
	}
	o.call = lincheck.Pending // never answered: not part of the history
	return o
}
