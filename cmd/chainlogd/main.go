// Command chainlogd runs one chainlog node.
//
//	chainlogd --id 1 --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 \
//	          --client-addr 127.0.0.1:8001 --data-dir /var/lib/chainlog/1
//
// --peers lists every member, this node included, with the address peers use
// to reach it. This node listens on its own entry unless --peer-listen says
// otherwise: when the entry is a hostname, it is resolved once, at bind time,
// and the node is deaf to peers if its address later changes (a container that
// is reattached to its network gets a new one). --peer-listen 0.0.0.0:7000 binds
// every address and keeps the hostname only as what peers dial.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/tejalgoyal2/chainlog/internal/daemon"
	"github.com/tejalgoyal2/chainlog/node"
	"github.com/tejalgoyal2/chainlog/raft"
	"github.com/tejalgoyal2/chainlog/store"
	"github.com/tejalgoyal2/chainlog/wal"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "chainlogd:", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		id            = flag.Uint64("id", 0, "this node's id (nonzero)")
		peersFlag     = flag.String("peers", "", "all members as id=host:port,... including this node")
		clientAddr    = flag.String("client-addr", "", "address to serve the client API on")
		peerListen    = flag.String("peer-listen", "", "address to bind for peer traffic (default: this node's own --peers entry)")
		dataDir       = flag.String("data-dir", "", "directory for the write-ahead log (empty: memory only, nothing survives a restart)")
		tick          = flag.Duration("tick", 10*time.Millisecond, "length of one raft tick")
		electionTicks = flag.Int("election-ticks", 30, "ticks without a leader before a follower campaigns (timeout is randomised up to twice this)")
		heartbeat     = flag.Int("heartbeat-ticks", 3, "ticks between leader heartbeats")
		preVote       = flag.Bool("pre-vote", true, "ask the others before campaigning, so a node that was cut off does not raise the term (every node of a cluster should use the same setting)")
		checkQuorum   = flag.Bool("check-quorum", true, "a leader steps down when a majority has not answered it for an election timeout, and nodes that recently heard from a leader ignore vote requests")
		snapshotEvery = flag.Uint64("snapshot-every", 10000, "compact the Raft log and the WAL once this many entries are applied past the last snapshot; the entries stay in the audit store (0: never)")
		debug         = flag.Bool("debug", false, "log at debug level")
	)
	flag.Parse()

	peers, err := parsePeers(*peersFlag)
	if err != nil {
		return err
	}
	self, ok := peers[raft.ID(*id)]
	if *id == 0 || !ok {
		return fmt.Errorf("--id %d must be nonzero and appear in --peers", *id)
	}
	if *clientAddr == "" {
		return fmt.Errorf("--client-addr is required")
	}

	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	storage, audit, restored, err := openStorage(*dataDir, log)
	if err != nil {
		return err
	}
	peerLis, err := net.Listen("tcp", peerBindAddr(self, *peerListen))
	if err != nil {
		return err
	}
	clientLis, err := net.Listen("tcp", *clientAddr)
	if err != nil {
		peerLis.Close()
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log.Info("starting", "id", *id, "peer_addr", self, "client_addr", *clientAddr, "members", len(peers))
	return daemon.Run(ctx, daemon.Config{
		ID: raft.ID(*id), Peers: peers,
		PeerListener: peerLis, ClientListener: clientLis,
		Storage: storage, Restored: restored, Audit: audit, SnapshotEvery: *snapshotEvery,
		TickInterval: *tick, ElectionTicks: *electionTicks, HeartbeatTicks: *heartbeat,
		PreVote: *preVote, CheckQuorum: *checkQuorum,
		Logger: log,
	})
}

// peerBindAddr is the address the peer listener binds: the --peer-listen flag
// if set, else the node's own entry in --peers.
func peerBindAddr(self, flag string) string {
	if flag != "" {
		return flag
	}
	return self
}

// openStorage picks the storage backend. With a data directory it opens the
// write-ahead log there and the audit store in its audit subdirectory, and
// returns the state the log recovered, so a restarted node resumes with its
// term, vote and log, and with every applied entry. Without one the node keeps
// everything in memory and a restart forgets it, which is only safe for
// experiments.
func openStorage(dir string, log *slog.Logger) (node.Storage, store.Store, raft.Restored, error) {
	if dir == "" {
		log.Warn("no --data-dir: state is memory only and a restart loses it")
		return &node.MemStorage{}, store.NewMem(), raft.Restored{}, nil
	}
	l, restored, err := wal.Open(dir)
	if err != nil {
		return nil, nil, raft.Restored{}, fmt.Errorf("open %s: %w", dir, err)
	}
	log.Info("wal opened", "dir", dir, "snapshot", restored.Snapshot.Index, "entries", len(restored.Entries), "term", restored.HardState.Term)
	audit, err := store.Open(filepath.Join(dir, "audit"), store.Options{Logger: log})
	if err != nil {
		l.Close()
		return nil, nil, raft.Restored{}, fmt.Errorf("open audit store in %s: %w", dir, err)
	}
	log.Info("audit store opened", "entries", audit.Len())
	return l, audit, restored, nil
}

// parsePeers parses "1=host:port,2=host:port".
func parsePeers(s string) (map[raft.ID]string, error) {
	if s == "" {
		return nil, fmt.Errorf("--peers is required")
	}
	out := make(map[raft.ID]string)
	for _, kv := range strings.Split(s, ",") {
		k, addr, ok := strings.Cut(kv, "=")
		id, err := strconv.ParseUint(k, 10, 64)
		if !ok || err != nil || id == 0 || addr == "" {
			return nil, fmt.Errorf("bad --peers entry %q, want id=host:port", kv)
		}
		if _, dup := out[raft.ID(id)]; dup {
			return nil, fmt.Errorf("duplicate id %d in --peers", id)
		}
		out[raft.ID(id)] = addr
	}
	return out, nil
}
