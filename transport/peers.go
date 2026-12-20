package transport

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"

	"github.com/tejalgoyal2/chainlog/raft"
	"github.com/tejalgoyal2/chainlog/transport/pb"
)

const (
	// queueSize bounds the messages waiting for one peer. At a 10 ms heartbeat
	// this is minutes of heartbeats, or a few hundred in-flight appends; past
	// it, the oldest-first FIFO is more stale than useful and new messages drop.
	queueSize = 512

	reconnectBase = 50 * time.Millisecond
	reconnectMax  = 2 * time.Second
)

// Peers sends raft messages to the other members of the cluster. It satisfies
// node.Transport.
//
// Each peer has its own bounded queue and a goroutine that owns one gRPC
// stream to it. Send only appends to the queue and never blocks: when a peer
// is slow or down its queue fills and further messages are dropped, which
// Raft treats like network loss and repairs by retransmitting. One bad peer
// therefore cannot slow the raft goroutine or the other peers.
type Peers struct {
	log   *slog.Logger
	peers map[raft.ID]*peer
	wg    sync.WaitGroup
	// dial opens one TCP connection to a peer. It resolves the peer's name
	// every time it runs: see run.
	dial func(ctx context.Context, addr string) (net.Conn, error)
}

type peer struct {
	id      raft.ID
	addr    string
	queue   chan *pb.Message
	dropped atomic.Uint64
}

// NewPeers prepares senders for every address in addrs (the other nodes; the
// caller leaves its own id out). Nothing connects until Start.
func NewPeers(addrs map[raft.ID]string, log *slog.Logger) *Peers {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	p := &Peers{log: log, peers: make(map[raft.ID]*peer, len(addrs)), dial: func(ctx context.Context, addr string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	}}
	for id, addr := range addrs {
		p.peers[id] = &peer{id: id, addr: addr, queue: make(chan *pb.Message, queueSize)}
	}
	return p
}

// Start launches one sender goroutine per peer. They stop when ctx ends; Wait
// blocks until they have.
func (p *Peers) Start(ctx context.Context) {
	for _, pr := range p.peers {
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			pr.run(ctx, p.dial, p.log.With("peer", uint64(pr.id), "addr", pr.addr))
		}()
	}
}

// Wait blocks until every sender goroutine has exited.
func (p *Peers) Wait() { p.wg.Wait() }

// Send queues m for m.To. It never blocks.
func (p *Peers) Send(m raft.Message) {
	pr, ok := p.peers[m.To]
	if !ok {
		return
	}
	// Convert before queueing: the raft goroutine may reuse the message's
	// entry slices once Send returns.
	select {
	case pr.queue <- toPB(m):
	default:
		pr.dropped.Add(1)
	}
}

// Dropped returns how many messages have been dropped for peer id because its
// queue was full.
func (p *Peers) Dropped(id raft.ID) uint64 {
	if pr, ok := p.peers[id]; ok {
		return pr.dropped.Load()
	}
	return 0
}

// run keeps a stream to the peer open, reconnecting with jittered exponential
// backoff, and pushes queued messages down it.
//
// The target uses the passthrough resolver and a dialer of our own, so the
// peer's name is looked up on every connection attempt. gRPC's default DNS
// resolver looks it up once and then at most every 30 seconds, and a peer whose
// address changed (a container reattached to its network, a rescheduled pod)
// stayed unreachable for that long, or was reached at the address of whoever
// had taken its old one.
func (pr *peer) run(ctx context.Context, dial func(context.Context, string) (net.Conn, error), log *slog.Logger) {
	conn, err := dialPeer(pr.addr, dial)
	if err != nil {
		log.Error("bad peer address", "err", err)
		return
	}
	defer conn.Close()
	client := pb.NewRaftClient(conn)

	delay := reconnectBase
	for ctx.Err() == nil {
		start := time.Now()
		err := pr.stream(ctx, client)
		if ctx.Err() != nil {
			return
		}
		// A stream that lived a while was healthy; restart the backoff.
		if time.Since(start) > reconnectMax {
			delay = reconnectBase
		}
		log.Warn("peer stream ended", "err", err, "retry_in", delay, "dropped", pr.dropped.Load())
		select {
		case <-ctx.Done():
			return
		case <-time.After(rand.N(delay) + delay/2):
		}
		delay = min(delay*2, reconnectMax)
	}
}

// dialPeer makes a client connection to addr that resolves its name on every
// connection attempt.
func dialPeer(addr string, dial func(context.Context, string) (net.Conn, error)) (*grpc.ClientConn, error) {
	return grpc.NewClient("passthrough:///"+addr,
		grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) { return dial(ctx, addr) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: reconnectBase, Multiplier: 1.6, Jitter: 0.2, MaxDelay: reconnectMax},
			MinConnectTimeout: time.Second,
		}),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 10 * time.Second, Timeout: 3 * time.Second, PermitWithoutStream: true}),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxRecvMsgSize)),
	)
}

// Fetch implements node.Fetcher: it opens a call to the node that sent the
// snapshot and hands the entries it streams back to fn, a response at a time.
// The call has its own connection, so a large transfer does not queue behind
// raft messages on the peer stream.
func (p *Peers) Fetch(ctx context.Context, from raft.ID, lo, hi uint64, fn func([]raft.Entry) error) error {
	pr, ok := p.peers[from]
	if !ok {
		return fmt.Errorf("transport: no address for node %d", from)
	}
	conn, err := dialPeer(pr.addr, p.dial)
	if err != nil {
		return err
	}
	defer conn.Close()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := pb.NewRaftClient(conn).Fetch(ctx, &pb.FetchRequest{FromIndex: lo, ToIndex: hi})
	if err != nil {
		return err
	}
	for next := lo; next <= hi; {
		resp, err := stream.Recv()
		if err != nil {
			return err
		}
		batch := make([]raft.Entry, len(resp.GetEntries()))
		for i, e := range resp.GetEntries() {
			re := raft.Entry{Index: e.GetIndex(), Term: e.GetTerm(), Data: e.GetData()}
			if re.PrevHash, err = toHash(e.GetPrevHash()); err != nil {
				return err
			}
			if re.Hash, err = toHash(e.GetHash()); err != nil {
				return err
			}
			batch[i] = re
		}
		if len(batch) == 0 {
			return errors.New("transport: the peer sent an empty batch")
		}
		if err := fn(batch); err != nil {
			return err
		}
		next += uint64(len(batch))
	}
	return nil
}

// stream opens one stream and sends until it breaks or ctx ends.
func (pr *peer) stream(ctx context.Context, client pb.RaftClient) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s, err := client.Peer(ctx)
	if err != nil {
		return err
	}
	for {
		select {
		case m := <-pr.queue:
			if err := s.Send(m); err != nil {
				return err
			}
		case <-s.Context().Done():
			return s.Context().Err()
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
