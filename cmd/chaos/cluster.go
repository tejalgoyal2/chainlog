package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/tejalgoyal2/chainlog/transport/pb"
)

// target is one chainlogd container and the client connection to it.
type target struct {
	id        int    // raft id, 1-based
	container string // docker container name
	conn      *grpc.ClientConn
	client    pb.ClientClient
}

// cluster is the five containers that docker-compose.yml defines. Faults go
// through the docker CLI; clients reach each node on a published port, so a
// node that is cut off from its peers can still be asked for its state.
type cluster struct {
	project string
	nodes   []*target
	// mismatches counts Status answers whose node id was not the one the
	// published port belongs to. Any is a failed run: the driver would be
	// talking to a different node than it thinks.
	mismatches atomic.Int64
	// netMu serializes docker network connect and disconnect. Docker Desktop
	// (Docker 29) forwarded a node's published port to another node after two
	// of them overlapped, and kept doing so until a restart: the host port of
	// one node answered as another for the rest of the run.
	netMu sync.Mutex
	// note records an event in the run's log; set by main.
	note func(format string, args ...any)
}

func newCluster(project string, size int) (*cluster, error) {
	c := &cluster{project: project}
	for i := 1; i <= size; i++ {
		// The reconnect backoff is short: after a restart the driver wants
		// the node back in use within a second, not after gRPC's default
		// backoff of up to two minutes.
		conn, err := grpc.NewClient(fmt.Sprintf("127.0.0.1:%d", 8000+i),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithConnectParams(grpc.ConnectParams{
				Backoff:           backoff.Config{BaseDelay: 50 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second},
				MinConnectTimeout: time.Second,
			}))
		if err != nil {
			return nil, err
		}
		c.nodes = append(c.nodes, &target{id: i, container: fmt.Sprintf("%s-n%d", project, i), conn: conn, client: pb.NewClientClient(conn)})
	}
	return c, nil
}

func (c *cluster) close() {
	for _, n := range c.nodes {
		n.conn.Close()
	}
}

func (c *cluster) peerNetwork() string { return c.project + "_peer" }

// docker runs the docker CLI and returns its combined output.
func docker(ctx context.Context, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "docker", args...)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	err := cmd.Run()
	s := strings.TrimSpace(out.String())
	if err != nil {
		return s, fmt.Errorf("docker %s: %w: %s", strings.Join(args, " "), err, s)
	}
	return s, nil
}

// nodeStatus is what the driver needs from a Status call.
type nodeStatus struct {
	node *target
	*pb.StatusResponse
}

// statuses asks every node for its status, ignoring those that do not answer
// within the timeout (killed, paused).
func (c *cluster) statuses(ctx context.Context, timeout time.Duration) []nodeStatus {
	type res struct {
		st  nodeStatus
		err error
	}
	ch := make(chan res, len(c.nodes))
	for _, n := range c.nodes {
		go func() {
			sctx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			r, err := n.client.Status(sctx, &pb.StatusRequest{})
			if err == nil && r.Id != uint64(n.id) {
				if c.mismatches.Add(1) <= 20 && c.note != nil {
					c.note("PORT MISMATCH port %d answered as node %d", 8000+n.id, r.Id)
				}
				err = fmt.Errorf("port %d answered as node %d", 8000+n.id, r.Id)
			}
			ch <- res{nodeStatus{n, r}, err}
		}()
	}
	var out []nodeStatus
	for range c.nodes {
		if r := <-ch; r.err == nil {
			out = append(out, r.st)
		}
	}
	return out
}

// leader returns the node that reports itself leader in the highest term. A
// paused or partitioned old leader still says "leader", but in an older term,
// so the highest term picks the real one. It returns nil when no node answers
// as leader.
func (c *cluster) leader(ctx context.Context) *target {
	var best *target
	var term uint64
	for _, st := range c.statuses(ctx, 400*time.Millisecond) {
		if st.State == "leader" && (best == nil || st.Term > term) {
			best, term = st.node, st.Term
		}
	}
	return best
}

func (c *cluster) node(id int) *target { return c.nodes[id-1] }

// Fault primitives. Each is one docker command, so what the log says happened
// is what the daemon was asked to do.

func (c *cluster) kill(ctx context.Context, n *target) error {
	_, err := docker(ctx, "kill", "-s", "KILL", n.container)
	return err
}

func (c *cluster) start(ctx context.Context, n *target) error {
	_, err := docker(ctx, "start", n.container)
	return err
}

func (c *cluster) pause(ctx context.Context, n *target) error {
	_, err := docker(ctx, "pause", n.container)
	return err
}

func (c *cluster) unpause(ctx context.Context, n *target) error {
	_, err := docker(ctx, "unpause", n.container)
	return err
}

// isolate takes the node off the peer network. Its published client port keeps
// working, because that sits on the client network.
func (c *cluster) isolate(ctx context.Context, n *target) error {
	c.netMu.Lock()
	defer c.netMu.Unlock()
	_, err := docker(ctx, "network", "disconnect", c.peerNetwork(), n.container)
	return err
}

// rejoin puts the node back on the peer network under its peer alias, which
// peers use to find it.
func (c *cluster) rejoin(ctx context.Context, n *target) error {
	c.netMu.Lock()
	defer c.netMu.Unlock()
	return c.connectPeer(ctx, n)
}

// connectPeer is rejoin for a caller that holds netMu.
func (c *cluster) connectPeer(ctx context.Context, n *target) error {
	_, err := docker(ctx, "network", "connect", "--alias", fmt.Sprintf("peer%d", n.id), "--ip", fmt.Sprintf("172.29.0.1%d", n.id), c.peerNetwork(), n.container)
	if err != nil && strings.Contains(err.Error(), "already exists") {
		return nil
	}
	return err
}

// splitNetwork is the network a minority side lives on while it is cut off
// from the majority: its members reach each other and nobody else.
func (c *cluster) splitNetwork(seq int) string { return fmt.Sprintf("%s_split%d", c.project, seq) }

// split moves the minority nodes onto their own network and off the peer
// network. Creating the network is part of the fault, so heal removes it.
func (c *cluster) split(ctx context.Context, seq int, minority []*target) error {
	c.netMu.Lock()
	defer c.netMu.Unlock()
	net := c.splitNetwork(seq)
	if _, err := docker(ctx, "network", "create", "--subnet", fmt.Sprintf("172.30.%d.0/24", seq), net); err != nil {
		return err
	}
	for _, n := range minority {
		if _, err := docker(ctx, "network", "connect", "--alias", fmt.Sprintf("peer%d", n.id), "--ip", fmt.Sprintf("172.30.%d.1%d", seq, n.id), net, n.container); err != nil {
			return err
		}
	}
	for _, n := range minority {
		if _, err := docker(ctx, "network", "disconnect", c.peerNetwork(), n.container); err != nil {
			return err
		}
	}
	return nil
}

// unsplit moves the minority back to the peer network and removes the split
// network.
func (c *cluster) unsplit(ctx context.Context, seq int, minority []*target) error {
	c.netMu.Lock()
	defer c.netMu.Unlock()
	net := c.splitNetwork(seq)
	var errs []error
	for _, n := range minority {
		errs = append(errs, c.connectPeer(ctx, n))
	}
	for _, n := range minority {
		_, err := docker(ctx, "network", "disconnect", net, n.container)
		errs = append(errs, err)
	}
	_, err := docker(ctx, "network", "rm", net)
	return errors.Join(append(errs, err)...)
}

// removeSplitNetworks deletes split networks a crashed run left behind.
func (c *cluster) removeSplitNetworks(ctx context.Context) {
	out, err := docker(ctx, "network", "ls", "--filter", "name="+c.project+"_split", "--format", "{{.Name}}")
	if err != nil {
		return
	}
	for _, net := range strings.Fields(out) {
		for _, n := range c.nodes {
			docker(ctx, "network", "disconnect", net, n.container) //nolint:errcheck // not connected is fine
		}
		docker(ctx, "network", "rm", net) //nolint:errcheck
	}
}

// healAll undoes every fault this driver can inject: unpauses and starts every
// container, puts every node back on the peer network, and removes split
// networks. Errors for a fault that is not active are expected and ignored.
func (c *cluster) healAll(ctx context.Context) {
	for _, n := range c.nodes {
		docker(ctx, "unpause", n.container) //nolint:errcheck // not paused is fine
		docker(ctx, "start", n.container)   //nolint:errcheck // already running is fine
	}
	c.removeSplitNetworks(ctx)
	for _, n := range c.nodes {
		c.rejoin(ctx, n) //nolint:errcheck // already connected is fine
	}
}
