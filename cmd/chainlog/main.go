// Command chainlog is the client for a chainlog cluster.
//
//	chainlog --nodes 127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003 append "hello"
//	chainlog --nodes ... read
//	chainlog --nodes ... status
//	chainlog --nodes ... verify
//
// append and read are served only by the leader, so the client tries each node
// until one accepts. status and verify print one line per node.
package main

import (
	"context"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/tejalgoyal2/chainlog/transport/pb"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "chainlog:", err)
		os.Exit(1)
	}
}

func run() error {
	nodes := flag.String("nodes", "127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003", "client addresses of the nodes")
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
	addrs := strings.Split(*nodes, ",")

	switch cmd := flag.Arg(0); cmd {
	case "append":
		if flag.NArg() != 2 {
			return errors.New("usage: append <text>")
		}
		return onLeader(addrs, *timeout, func(ctx context.Context, c pb.ClientClient) error {
			r, err := c.Append(ctx, &pb.AppendRequest{Data: []byte(flag.Arg(1))})
			if err != nil {
				return err
			}
			fmt.Printf("index %d term %d hash %s\n", r.Index, r.Term, hex.EncodeToString(r.Hash))
			return nil
		})
	case "read":
		return onLeader(addrs, *timeout, func(ctx context.Context, c pb.ClientClient) error {
			r, err := c.Read(ctx, &pb.ReadRequest{})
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
			return fmt.Sprintf("id %d %s term %d leader %d commit %d applied %d last %d head %s",
				r.Id, r.State, r.Term, r.Leader, r.Commit, r.Applied, r.LastIndex, short(r.HeadHash)), nil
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

// onLeader runs f against each node in turn until one is the leader and the
// call succeeds. A node that is down, or not the leader, is skipped. Any other
// error (a write lost to a leader change, a timeout) is returned as is: the
// caller decides whether retrying is safe.
func onLeader(addrs []string, timeout time.Duration, f func(context.Context, pb.ClientClient) error) error {
	var errs []error
	for _, addr := range addrs {
		conn, c, err := dial(addr)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", addr, err))
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		err = f(ctx, c)
		cancel()
		conn.Close()
		switch status.Code(err) {
		case codes.OK:
			return nil
		case codes.FailedPrecondition, codes.Unavailable:
			errs = append(errs, fmt.Errorf("%s: %w", addr, err))
		default:
			return fmt.Errorf("%s: %w", addr, err)
		}
	}
	return fmt.Errorf("no leader answered: %w", errors.Join(errs...))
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
