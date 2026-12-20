// Package daemon wires one chainlog node together: the raft runtime, the peer
// sender, and the two gRPC servers. cmd/chainlogd runs it as a process and the
// integration tests run several in one process.
package daemon

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/tejalgoyal2/chainlog/node"
	"github.com/tejalgoyal2/chainlog/raft"
	"github.com/tejalgoyal2/chainlog/store"
	"github.com/tejalgoyal2/chainlog/transport"
)

// Config describes one node.
type Config struct {
	ID raft.ID
	// Peers maps every member of the cluster, this node included, to its peer
	// address. This node's own entry is only used to list it as a member; the
	// node serves on PeerListener.
	Peers map[raft.ID]string

	PeerListener   net.Listener
	ClientListener net.Listener

	Storage  node.Storage
	Restored raft.Restored
	// Audit is the store of applied entries; nil means in memory.
	Audit store.Store
	// SnapshotEvery is node.Config.SnapshotEvery.
	SnapshotEvery uint64

	TickInterval   time.Duration
	ElectionTicks  int
	HeartbeatTicks int
	PreVote        bool
	CheckQuorum    bool

	Logger *slog.Logger
}

// Run starts the node and blocks until ctx is cancelled (it then returns nil)
// or something fails. It closes both listeners and the storage.
func Run(ctx context.Context, cfg Config) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	members := make([]raft.ID, 0, len(cfg.Peers))
	others := make(map[raft.ID]string, len(cfg.Peers))
	for id, addr := range cfg.Peers {
		members = append(members, id)
		if id != cfg.ID {
			others[id] = addr
		}
	}
	peers := transport.NewPeers(others, cfg.Logger)
	n, err := node.New(node.Config{
		ID: cfg.ID, Peers: members,
		TickInterval: cfg.TickInterval, ElectionTicks: cfg.ElectionTicks, HeartbeatTicks: cfg.HeartbeatTicks,
		PreVote: cfg.PreVote, CheckQuorum: cfg.CheckQuorum,
		Storage: cfg.Storage, Restored: cfg.Restored, Transport: peers, Logger: cfg.Logger,
		Audit: cfg.Audit, SnapshotEvery: cfg.SnapshotEvery, Fetcher: peers,
	})
	if err != nil {
		cfg.PeerListener.Close()
		cfg.ClientListener.Close()
		cfg.Storage.Close()
		if cfg.Audit != nil {
			cfg.Audit.Close()
		}
		return err
	}

	peerSrv := transport.NewServer()
	transport.RegisterPeer(peerSrv, n, cfg.Logger)
	clientSrv := transport.NewServer()
	transport.RegisterClient(clientSrv, n)

	var wg sync.WaitGroup
	errs := make(chan error, 3)
	serve := func(name string, f func() error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := f(); err != nil {
				errs <- fmt.Errorf("%s: %w", name, err)
			}
		}()
	}
	serve("node", func() error { return n.Run(ctx) })
	serve("peer server", func() error { return peerSrv.Serve(cfg.PeerListener) })
	serve("client server", func() error { return clientSrv.Serve(cfg.ClientListener) })
	peers.Start(ctx)

	// The first of: caller cancels, the node fails, a server dies.
	var first error
	select {
	case <-ctx.Done():
	case first = <-errs:
	case <-n.Done():
	}
	cancel()
	// Stop, not GracefulStop: peers keep long-lived streams open, so a
	// graceful stop would wait on them forever.
	peerSrv.Stop()
	clientSrv.Stop()
	wg.Wait()
	peers.Wait()
	close(errs)
	for err := range errs {
		first = errors.Join(first, err)
	}
	return first
}
