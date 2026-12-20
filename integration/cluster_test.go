// Package integration runs real chainlog nodes in one process over real gRPC
// on localhost, and checks and measures the whole stack: transport, runtime
// and raft core.
package integration

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/tejalgoyal2/chainlog/internal/daemon"
	"github.com/tejalgoyal2/chainlog/node"
	"github.com/tejalgoyal2/chainlog/raft"
	"github.com/tejalgoyal2/chainlog/transport/pb"
)

// Timing used by every test here; the same as chainlogd's defaults.
const (
	tick           = 10 * time.Millisecond
	electionTicks  = 30
	heartbeatTicks = 3
)

type member struct {
	id         raft.ID
	peerAddr   string
	clientAddr string
	store      *node.MemStorage

	peerLis, clientLis net.Listener // held until the member starts
	cancel             context.CancelFunc
	done               chan error
	conn               *grpc.ClientConn
	client             pb.ClientClient
}

type cluster struct {
	members []*member
	peers   map[raft.ID]string
	leader  atomic.Int32 // index into members of the last known leader
}

func listen(t testing.TB) net.Listener {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// newCluster starts size nodes and a client connection to each.
func newCluster(t testing.TB, size int) *cluster {
	c := &cluster{peers: map[raft.ID]string{}}
	for i := 1; i <= size; i++ {
		m := &member{id: raft.ID(i), store: &node.MemStorage{}, peerLis: listen(t), clientLis: listen(t)}
		m.peerAddr, m.clientAddr = m.peerLis.Addr().String(), m.clientLis.Addr().String()
		c.peers[m.id] = m.peerAddr
		conn, err := grpc.NewClient(m.clientAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		m.conn, m.client = conn, pb.NewClientClient(conn)
		c.members = append(c.members, m)
	}
	for _, m := range c.members {
		c.start(t, m)
	}
	t.Cleanup(func() {
		for _, m := range c.members {
			c.stop(t, m)
			m.conn.Close()
		}
	})
	return c
}

// start boots m from whatever its storage holds. After a stop the listeners are
// reopened on the same addresses.
func (c *cluster) start(t testing.TB, m *member) {
	var err error
	if m.peerLis == nil {
		if m.peerLis, err = relisten(m.peerAddr); err != nil {
			t.Fatal(err)
		}
		if m.clientLis, err = relisten(m.clientAddr); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	m.cancel, m.done = cancel, make(chan error, 1)
	cfg := daemon.Config{
		ID: m.id, Peers: c.peers,
		PeerListener: m.peerLis, ClientListener: m.clientLis,
		Storage: m.store, Restored: m.store.Restored(),
		TickInterval: tick, ElectionTicks: electionTicks, HeartbeatTicks: heartbeatTicks,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	m.peerLis, m.clientLis = nil, nil
	go func() { m.done <- daemon.Run(ctx, cfg) }()
}

func relisten(addr string) (net.Listener, error) {
	var err error
	for i := 0; i < 50; i++ {
		var l net.Listener
		if l, err = net.Listen("tcp", addr); err == nil {
			return l, nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	return nil, err
}

func (c *cluster) stop(t testing.TB, m *member) {
	if m.cancel == nil {
		return
	}
	m.cancel()
	if err := <-m.done; err != nil {
		t.Errorf("node %d: %v", m.id, err)
	}
	m.cancel = nil
}

// append writes data through the cluster, starting at the last known leader
// and moving on when a node is down or not the leader. It returns when one
// node accepts or ctx ends.
func (c *cluster) append(ctx context.Context, data []byte) (*pb.AppendResponse, error) {
	start := int(c.leader.Load())
	for attempt := 0; ctx.Err() == nil; attempt++ {
		i := (start + attempt) % len(c.members)
		cctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		r, err := c.members[i].client.Append(cctx, &pb.AppendRequest{Data: data})
		cancel()
		if err == nil {
			c.leader.Store(int32(i))
			return r, nil
		}
		if attempt%len(c.members) == len(c.members)-1 {
			time.Sleep(5 * time.Millisecond) // a full lap without a leader
		}
	}
	return nil, ctx.Err()
}

func (c *cluster) status(ctx context.Context, m *member) (*pb.StatusResponse, error) {
	return m.client.Status(ctx, &pb.StatusRequest{})
}

// leaderMember waits for a node that reports itself leader.
func (c *cluster) leaderMember(ctx context.Context) (*member, error) {
	for ctx.Err() == nil {
		for _, m := range c.members {
			if m.cancel == nil {
				continue
			}
			sctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
			st, err := c.status(sctx, m)
			cancel()
			if err == nil && st.State == "leader" {
				return m, nil
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	return nil, errors.New("no leader")
}

// converge waits until every running node has applied at least n entries and
// all of them report the same head hash. Call it only while no writes are in
// flight.
func (c *cluster) converge(ctx context.Context, n uint64) error {
	for ctx.Err() == nil {
		var head []byte
		ok := true
		for _, m := range c.members {
			if m.cancel == nil {
				continue
			}
			sctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
			st, err := c.status(sctx, m)
			cancel()
			if err != nil || st.Length < n || (head != nil && string(head) != string(st.HeadHash)) {
				ok = false
				break
			}
			head = st.HeadHash
		}
		if ok {
			return nil
		}
		time.Sleep(10 * time.Millisecond)
	}
	return fmt.Errorf("nodes did not converge on %d entries: %w", n, ctx.Err())
}

// verifyAll checks every running node's chain.
func (c *cluster) verifyAll(ctx context.Context, t testing.TB) {
	for _, m := range c.members {
		if m.cancel == nil {
			continue
		}
		v, err := m.client.Verify(ctx, &pb.VerifyRequest{})
		if err != nil || v.Tampered {
			t.Fatalf("node %d verify: %v %v", m.id, v, err)
		}
	}
}
