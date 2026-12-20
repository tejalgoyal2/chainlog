package integration

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/tejalgoyal2/chainlog/raft"
	"github.com/tejalgoyal2/chainlog/transport/pb"
)

// proxy forwards TCP to target and counts the bytes each way, so a test can say
// how much a node was sent.
type proxy struct {
	l        net.Listener
	target   string
	c2s, s2c atomic.Uint64 // bytes from the dialing side to target, and back
	wg       sync.WaitGroup
}

// countWriter adds what it writes to n as it goes, so a reader can see the
// count while a connection is still open.
type countWriter struct {
	w io.Writer
	n *atomic.Uint64
}

func (c countWriter) Write(b []byte) (int, error) {
	k, err := c.w.Write(b)
	c.n.Add(uint64(k))
	return k, err
}

func startProxy(t testing.TB, target string) *proxy {
	p := &proxy{l: listen(t), target: target}
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		for {
			c, err := p.l.Accept()
			if err != nil {
				return
			}
			p.wg.Add(1)
			go func() {
				defer p.wg.Done()
				defer c.Close()
				s, err := net.Dial("tcp", p.target)
				if err != nil {
					return
				}
				defer s.Close()
				done := make(chan struct{}, 2)
				go func() { _, _ = io.Copy(countWriter{s, &p.c2s}, c); s.Close(); done <- struct{}{} }()
				go func() { _, _ = io.Copy(countWriter{c, &p.s2c}, s); c.Close(); done <- struct{}{} }()
				<-done
				<-done
			}()
		}
	}()
	t.Cleanup(func() { p.l.Close(); p.wg.Wait() })
	return p
}

func (p *proxy) addr() string { return p.l.Addr().String() }

// dirBytes sums the sizes of the files directly in dir whose names end in suffix.
func dirBytes(t testing.TB, dir, suffix string) (bytes int64, files int) {
	des, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, de := range des {
		if de.IsDir() || !strings.HasSuffix(de.Name(), suffix) {
			continue
		}
		fi, err := de.Info()
		if err != nil {
			t.Fatal(err)
		}
		bytes += fi.Size()
		files++
	}
	return
}

// appendMany appends n 128-byte entries through the cluster with the given
// number of concurrent clients.
func appendMany(t testing.TB, c *cluster, n, clients int) time.Duration {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	payload := make([]byte, 128)
	var next atomic.Int64
	var wg sync.WaitGroup
	begin := time.Now()
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for next.Add(1) <= int64(n) {
				if _, err := c.append(ctx, payload); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	return time.Since(begin)
}

func measureEntries() int {
	if v, err := strconv.Atoi(os.Getenv("CHAINLOG_SNAP_ENTRIES")); err == nil && v > 0 {
		return v
	}
	return 1_000_000
}

// TestMeasureSnapshots measures what compaction changes: the bytes on disk and
// the time to restart after many entries, and the time and bytes it takes a
// follower to catch up after a long absence. It is skipped unless
// CHAINLOG_MEASURE=1:
//
//	CHAINLOG_MEASURE=1 go test -run TestMeasureSnapshots -v -count=1 -timeout 1h ./integration/
//
// CHAINLOG_SNAP_ENTRIES sets the number of entries (default 1,000,000). Run it
// without -race. Everything is one process on loopback; each node writes a real
// write-ahead log and audit store with full fsync in a temporary directory.
func TestMeasureSnapshots(t *testing.T) {
	if os.Getenv("CHAINLOG_MEASURE") != "1" {
		t.Skip("set CHAINLOG_MEASURE=1 to run")
	}
	t.Logf("machine: %s/%s, %d CPUs, %s; entries of 128 bytes", runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), runtime.Version())
	if os.Getenv("CHAINLOG_SKIP_DISK") == "" {
		for _, every := range []uint64{0, 10000} {
			measureDisk(t, every, measureEntries())
		}
	}
	if os.Getenv("CHAINLOG_SKIP_CATCHUP") == "" {
		for _, every := range []uint64{0, 10000} {
			measureCatchUp(t, every, measureEntries()/5)
		}
	}
}

func measureDisk(t *testing.T, every uint64, entries int) {
	c := newClusterWith(t, 3, every)
	took := appendMany(t, c, entries, 64)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	if err := c.converge(ctx, uint64(entries)); err != nil {
		t.Fatal(err)
	}
	c.stopAll(t)

	var wal, audit, total int64
	var walFiles int
	for _, m := range c.members {
		w, nf := dirBytes(t, m.dir, ".wal")
		a, _ := dirBytes(t, filepath.Join(m.dir, "audit"), ".seg")
		wal += w
		audit += a
		walFiles += nf
	}
	total = wal + audit
	n := int64(len(c.members))

	// Restart time to ready, for one node at a time with the others stopped:
	// from starting the process loop to the first Status answered. The files
	// are in the page cache, so this is the cost of reading and checking them,
	// not of the disk.
	var restarts []time.Duration
	for i := 0; i < 3; i++ {
		m := c.members[0]
		begin := time.Now()
		c.start(t, m)
		if st := waitLength(t, ctx, m, uint64(entries)); st == nil {
			t.Fatal("restarted node never reported the length")
		}
		restarts = append(restarts, time.Since(begin))
		c.stop(t, m)
	}
	sort.Slice(restarts, func(i, j int) bool { return restarts[i] < restarts[j] })

	// The same with every node restarted together: from starting the three
	// processes to the first node reporting every entry applied. This is the
	// number that can be compared with a build that applies entries only once
	// a leader has told the node its commit index.
	var all []time.Duration
	for i := 0; i < 3; i++ {
		begin := time.Now()
		c.startAll(t)
		if st := waitLength(t, ctx, c.members[0], uint64(entries)); st == nil {
			t.Fatal("the cluster never reported the length")
		}
		all = append(all, time.Since(begin))
		for _, m := range c.members[1:] {
			waitLength(t, ctx, m, uint64(entries)) // every node is serving before any is stopped
		}
		c.stopAll(t)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	t.Logf("disk: snapshot-every %d, %d entries in %v (%.0f/s): per node WAL %.1f MB in %.1f files, audit store %.1f MB, total %.1f MB; restart to ready, one node alone (3 runs) %v %v %v; all three nodes (3 runs) %v %v %v",
		every, entries, took.Round(time.Second), float64(entries)/took.Seconds(),
		float64(wal/n)/1e6, float64(walFiles)/float64(n), float64(audit/n)/1e6, float64(total/n)/1e6,
		restarts[0], restarts[1], restarts[2], all[0], all[1], all[2])
}

func measureCatchUp(t *testing.T, every uint64, away int) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	// Every node is reached through a proxy, so the bytes sent toward the
	// returning node can be counted wherever they come from.
	cl := newProxiedCluster(t, 3, every)
	if _, err := cl.c.append(ctx, make([]byte, 128)); err != nil {
		t.Fatal(err)
	}
	appendMany(t, cl.c, 1000, 16)
	victim := cl.c.members[2]
	cl.c.stop(t, victim)
	took := appendMany(t, cl.c, away, 64)

	lead, err := cl.c.leaderMember(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ls, err := cl.c.status(ctx, lead)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range cl.proxies {
		p.c2s.Store(0)
		p.s2c.Store(0)
	}
	begin := time.Now()
	cl.c.start(t, victim)
	st := waitLength(t, ctx, victim, ls.Length)
	caught := time.Since(begin)
	// Bytes toward the victim: what was sent into its proxy by the leader's
	// stream, and what other nodes' proxies sent back (a fetch is a reply).
	var toVictim uint64
	for i, p := range cl.proxies {
		if i == 2 {
			toVictim += p.c2s.Load()
		} else {
			toVictim += p.s2c.Load()
		}
	}
	t.Logf("catch-up: snapshot-every %d, node down while %d entries were appended (%v): caught up %d entries in %v, %.1f MB sent toward it, snapshots installed %d, leader's log starts after %d",
		every, away, took.Round(time.Second), ls.Length-1000, caught.Round(time.Millisecond), float64(toVictim)/1e6, st.Installed, ls.SnapshotIndex)
}

// waitLength polls m's Status over a connection of its own, opened after the
// node was started so that the client's reconnect backoff is not in the time,
// until it reports at least length applied entries.
func waitLength(t testing.TB, ctx context.Context, m *member, length uint64) *pb.StatusResponse {
	conn, err := grpc.NewClient(m.clientAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := pb.NewClientClient(conn)
	for ctx.Err() == nil {
		sctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		st, err := client.Status(sctx, &pb.StatusRequest{}, grpc.WaitForReady(true))
		cancel()
		if err == nil && st.Length >= length {
			return st
		}
		time.Sleep(time.Millisecond)
	}
	return nil
}

type proxied struct {
	c       *cluster
	proxies []*proxy
}

// newProxiedCluster is newClusterWith with every node's peer address pointing
// at a counting proxy in front of the real one.
func newProxiedCluster(t testing.TB, size int, snapEvery uint64) *proxied {
	c := &cluster{peers: map[raft.ID]string{}, snapEvery: snapEvery}
	p := &proxied{c: c}
	for i := 1; i <= size; i++ {
		m := &member{id: raft.ID(i), dir: t.TempDir(), peerLis: listen(t), clientLis: listen(t)}
		m.peerAddr, m.clientAddr = m.peerLis.Addr().String(), m.clientLis.Addr().String()
		px := startProxy(t, m.peerAddr)
		p.proxies = append(p.proxies, px)
		c.peers[m.id] = px.addr()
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
	return p
}
