package main

import (
	"context"
	"slices"
	"strconv"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/tejalgoyal2/chainlog/raft"
	"github.com/tejalgoyal2/chainlog/transport"
	"github.com/tejalgoyal2/chainlog/transport/pb"
)

// ack is an acknowledged append, kept so the final check can find it in every
// node's log.
type ack struct {
	clientID, seq uint64
	index         uint64
	hash          raft.Hash
}

// failoverProbe times how long a cluster without a leader takes to accept
// writes again. It is a client of its own, outside the history: it keeps going
// while the worker clients wait behind the history's quiet-point gate, so its
// number is not stretched by the driver's own bookkeeping. Its appends are in
// the log, and the final check finds every one of them.
type failoverProbe struct {
	cl       *cluster
	clk      clock
	clientID uint64
	seq      uint64

	mu      sync.Mutex
	acks    []ack
	samples []time.Duration
	failed  int // kills after which no append succeeded within the limit
	cmdTook []time.Duration
}

// recordKillLatency keeps how long each docker kill command took, which is
// part of every failover sample.
func (p *failoverProbe) recordKillLatency(d time.Duration) {
	p.mu.Lock()
	p.cmdTook = append(p.cmdTook, d)
	p.mu.Unlock()
}

func newFailoverProbe(cl *cluster, clk clock) *failoverProbe {
	return &failoverProbe{cl: cl, clk: clk, clientID: randomClientID()}
}

// measure appends one entry, retrying the same sequence number across nodes
// every few milliseconds, and returns the time from killed (a driver clock
// reading taken when docker kill returned) to the acknowledgement.
func (p *failoverProbe) measure(ctx context.Context, killed int64, limit time.Duration) (time.Duration, bool) {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	p.seq++
	req := &pb.AppendRequest{Data: []byte("failover probe"), ClientId: p.clientID, Seq: p.seq}
	hint := 0
	for attempt := 0; ctx.Err() == nil; attempt++ {
		n := p.cl.node(1 + attempt%len(p.cl.nodes))
		if hint != 0 {
			n = p.cl.node(hint)
		}
		actx, acancel := context.WithTimeout(ctx, time.Second)
		var md metadata.MD
		r, err := n.client.Append(actx, req, grpc.Trailer(&md))
		acancel()
		if err == nil {
			d := time.Duration(p.clk.now() - killed)
			a := ack{clientID: p.clientID, seq: p.seq, index: r.Index}
			copy(a.hash[:], r.Hash)
			p.mu.Lock()
			p.acks = append(p.acks, a)
			p.samples = append(p.samples, d)
			p.mu.Unlock()
			return d, true
		}
		hint = 0
		if status.Code(err) == codes.FailedPrecondition {
			if v := md.Get(transport.LeaderHeader); len(v) > 0 {
				if id, perr := strconv.Atoi(v[0]); perr == nil && id >= 1 && id <= len(p.cl.nodes) {
					hint = id
				}
			}
		}
		sleepCtx(ctx, 15*time.Millisecond)
	}
	p.mu.Lock()
	p.failed++
	p.mu.Unlock()
	return 0, false
}

// percentile returns the p-th percentile (nearest rank) of the samples.
func percentile(samples []time.Duration, p int) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	s := slices.Clone(samples)
	slices.Sort(s)
	rank := (p*len(s) + 99) / 100
	return s[max(rank, 1)-1]
}
