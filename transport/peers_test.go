package transport

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/tejalgoyal2/chainlog/raft"
	"github.com/tejalgoyal2/chainlog/transport/pb"
)

// sink is a peer that counts the messages it receives.
type sink struct {
	pb.UnimplementedRaftServer
	got atomic.Int64
}

func (s *sink) Peer(stream pb.Raft_PeerServer) error {
	for {
		if _, err := stream.Recv(); err != nil {
			if err == io.EOF {
				return stream.SendAndClose(&pb.PeerAck{})
			}
			return err
		}
		s.got.Add(1)
	}
}

func startSink(t *testing.T) (*sink, net.Listener, *grpc.Server) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &sink{}
	srv := grpc.NewServer()
	pb.RegisterRaftServer(srv, s)
	go srv.Serve(l)
	t.Cleanup(srv.Stop)
	return s, l, srv
}

// A peer that moves to another address, as a container does when it is
// reattached to its network, is found again on the next reconnect: the name is
// resolved on every connection attempt, not once.
func TestPeerFollowsNameToNewAddress(t *testing.T) {
	oldSink, oldLis, oldSrv := startSink(t)
	newSink, newLis, _ := startSink(t)

	var mu sync.Mutex
	target := oldLis.Addr().String()
	var lookups atomic.Int64
	p := NewPeers(map[raft.ID]string{2: "node2:7000"}, nil)
	p.dial = func(ctx context.Context, name string) (net.Conn, error) {
		if name != "node2:7000" {
			t.Errorf("dialed %q, want the name from the peers map", name)
		}
		lookups.Add(1)
		mu.Lock()
		defer mu.Unlock()
		return (&net.Dialer{}).DialContext(ctx, "tcp", target)
	}
	ctx, cancel := context.WithCancel(context.Background())
	p.Start(ctx)
	t.Cleanup(func() { cancel(); p.Wait() })

	waitFor := func(what string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for !cond() {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s", what)
			}
			p.Send(raft.Message{Type: raft.MsgApp, From: 1, To: 2, Term: 1})
			time.Sleep(20 * time.Millisecond)
		}
	}
	waitFor("a message at the old address", func() bool { return oldSink.got.Load() > 0 })

	// The peer moves: its name now leads to the new listener, and the old one
	// goes away, which ends the stream.
	mu.Lock()
	target = newLis.Addr().String()
	mu.Unlock()
	oldSrv.Stop()
	waitFor("a message at the new address", func() bool { return newSink.got.Load() > 0 })
	if lookups.Load() < 2 {
		t.Errorf("name looked up %d times, want a lookup per connection", lookups.Load())
	}
}
