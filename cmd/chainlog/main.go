// Command chainlog is the client for a chainlog cluster.
//
//	chainlog --nodes 1=127.0.0.1:8001,2=127.0.0.1:8002,3=127.0.0.1:8003 append "hello"
//	chainlog --nodes ... read
//	chainlog --nodes ... status
//	chainlog --nodes ... verify
//
// append and read are served only by the leader, so the client tries nodes
// until one accepts, and follows the leader id a follower reports when --nodes
// gives ids. status and verify print one line per node.
package main

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/tejalgoyal2/chainlog/transport"
	"github.com/tejalgoyal2/chainlog/transport/pb"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "chainlog:", err)
		os.Exit(1)
	}
}

func run() error {
	nodes := flag.String("nodes", "1=127.0.0.1:8001,2=127.0.0.1:8002,3=127.0.0.1:8003", "client addresses of the nodes, as host:port or id=host:port")
	timeout := flag.Duration("timeout", 5*time.Second, "per-node request timeout")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: chainlog [--nodes a,b,c] [--timeout d] append <text> | read | status | verify")
		flag.PrintDefaults()
	}
	flag.Parse()
	if flag.NArg() == 0 {
		flag.Usage()
		return errors.New("missing command")
	}
	targets, err := parseNodes(*nodes)
	if err != nil {
		return err
	}
	addrs := make([]string, len(targets))
	for i, t := range targets {
		addrs[i] = t.addr
	}

	switch cmd := flag.Arg(0); cmd {
	case "append":
		if flag.NArg() != 2 {
			return errors.New("usage: append <text>")
		}
		// One random client id per run and one request, so every retry below
		// carries the same (client id, seq) and cannot add a second entry.
		clientID := randomID()
		return onLeader(targets, *timeout, func(ctx context.Context, c pb.ClientClient, trailer *metadata.MD) error {
			r, err := c.Append(ctx, &pb.AppendRequest{Data: []byte(flag.Arg(1)), ClientId: clientID, Seq: 1}, grpc.Trailer(trailer))
			if err != nil {
				return err
			}
			note := ""
			if r.Duplicate {
				note = " (already applied; this is the original)"
			}
			fmt.Printf("index %d term %d hash %s%s\n", r.Index, r.Term, hex.EncodeToString(r.Hash), note)
			return nil
		})
	case "read":
		return onLeader(targets, *timeout, func(ctx context.Context, c pb.ClientClient, trailer *metadata.MD) error {
			r, err := c.Read(ctx, &pb.ReadRequest{}, grpc.Trailer(trailer))
			if err != nil {
				return err
			}
			fmt.Printf("length %d head %s\n", r.Length, hex.EncodeToString(r.HeadHash))
			return nil
		})
	case "status":
		return eachNode(addrs, *timeout, func(ctx context.Context, c pb.ClientClient) (string, error) {
			r, err := c.Status(ctx, &pb.StatusRequest{})
			if err != nil {
				return "", err
			}
			return fmt.Sprintf("id %d %s term %d leader %d commit %d applied %d last %d dups %d head %s",
				r.Id, r.State, r.Term, r.Leader, r.Commit, r.Applied, r.LastIndex, r.Duplicates, short(r.HeadHash)), nil
		})
	case "verify":
		return eachNode(addrs, *timeout, func(ctx context.Context, c pb.ClientClient) (string, error) {
			r, err := c.Verify(ctx, &pb.VerifyRequest{})
			if err != nil {
				return "", err
			}
			if r.Tampered {
				return fmt.Sprintf("TAMPERED at index %d (%s), %d entries checked", r.FirstBadIndex, r.Reason, r.Checked), nil
			}
			return fmt.Sprintf("ok, %d entries verify", r.Checked), nil
		})
	default:
		flag.Usage()
		return fmt.Errorf("unknown command %q", cmd)
	}
}

// randomID returns a nonzero random client id. 64 random bits make a clash
// between two clients negligible.
func randomID() uint64 {
	for {
		var b [8]byte
		if _, err := rand.Read(b[:]); err != nil {
			panic(err) // crypto/rand does not fail on supported platforms
		}
		if id := binary.BigEndian.Uint64(b[:]); id != 0 {
			return id
		}
	}
}

func short(h []byte) string {
	s := hex.EncodeToString(h)
	if len(s) > 8 {
		s = s[:8]
	}
	return s
}

func dial(addr string) (*grpc.ClientConn, pb.ClientClient, error) {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, nil, err
	}
	return conn, pb.NewClientClient(conn), nil
}

// attemptsPerNode is how many laps over the nodes onLeader makes before it
// gives up, which is enough to ride out one leader election.
const attemptsPerNode = 3

// onLeader runs f against nodes until one is the leader and the call succeeds.
// A node that is down, or not the leader, is skipped; when a follower names the
// leader and the leader's id is known from --nodes, the next call goes straight
// there. A timeout or a write lost to a leader change is retried too, which is
// safe because f sends the same client id and sequence number every time and
// the cluster answers a repeat with the original entry. Any other error is
// returned as is.
func onLeader(nodes []target, timeout time.Duration, f func(context.Context, pb.ClientClient, *metadata.MD) error) error {
	var errs []error
	hint := -1
	for attempt := 0; attempt < attemptsPerNode*len(nodes); attempt++ {
		i := attempt % len(nodes)
		if hint >= 0 {
			i, hint = hint, -1
		} else if i == 0 && attempt > 0 {
			time.Sleep(200 * time.Millisecond) // a full lap without a leader: let an election finish
		}
		addr := nodes[i].addr
		conn, c, err := dial(addr)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", addr, err))
			continue
		}
		var trailer metadata.MD
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		err = f(ctx, c, &trailer)
		cancel()
		conn.Close()
		switch status.Code(err) {
		case codes.OK:
			return nil
		case codes.FailedPrecondition, codes.Unavailable, codes.Aborted, codes.DeadlineExceeded:
			errs = append(errs, fmt.Errorf("%s: %w", addr, err))
			hint = leaderHint(nodes, trailer)
		default:
			return fmt.Errorf("%s: %w", addr, err)
		}
	}
	return fmt.Errorf("no leader answered: %w", errors.Join(errs...))
}

// leaderHint returns the index in nodes of the leader a follower named in its
// trailer, or -1 when it named none or that id is not in nodes.
func leaderHint(nodes []target, trailer metadata.MD) int {
	v := trailer.Get(transport.LeaderHeader)
	if len(v) == 0 {
		return -1
	}
	id, err := strconv.ParseUint(v[0], 10, 64)
	if err != nil || id == 0 {
		return -1
	}
	return slices.IndexFunc(nodes, func(t target) bool { return t.id == id })
}

// target is one node of --nodes. id is zero when the flag gave only an address.
type target struct {
	id   uint64
	addr string
}

// parseNodes parses "host:port,host:port" or "1=host:port,2=host:port". Giving
// ids lets the client follow a not-leader hint straight to the leader.
func parseNodes(s string) ([]target, error) {
	var out []target
	for _, kv := range strings.Split(s, ",") {
		k, addr, ok := strings.Cut(kv, "=")
		if !ok {
			out = append(out, target{addr: kv})
			continue
		}
		id, err := strconv.ParseUint(k, 10, 64)
		if err != nil || id == 0 || addr == "" {
			return nil, fmt.Errorf("bad --nodes entry %q, want host:port or id=host:port", kv)
		}
		out = append(out, target{id: id, addr: addr})
	}
	return out, nil
}

// eachNode prints one line per node and fails if any node could not answer.
func eachNode(addrs []string, timeout time.Duration, f func(context.Context, pb.ClientClient) (string, error)) error {
	var failed bool
	for _, addr := range addrs {
		conn, c, err := dial(addr)
		if err == nil {
			var line string
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			line, err = f(ctx, c)
			cancel()
			conn.Close()
			if err == nil {
				fmt.Printf("%s  %s\n", addr, line)
				continue
			}
		}
		failed = true
		fmt.Printf("%s  unreachable: %v\n", addr, status.Convert(err).Message())
	}
	if failed {
		return errors.New("some nodes did not answer")
	}
	return nil
}
