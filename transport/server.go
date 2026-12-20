package transport

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"

	"github.com/tejalgoyal2/chainlog/node"
	"github.com/tejalgoyal2/chainlog/transport/pb"
)

// NewServer returns a gRPC server configured for chainlog. Peers send
// keepalive pings every 10 s, so the policy must allow pings that frequent.
func NewServer() *grpc.Server {
	return grpc.NewServer(grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
		MinTime:             5 * time.Second,
		PermitWithoutStream: true,
	}))
}

// RegisterPeer serves raft messages from other nodes into n.
func RegisterPeer(s *grpc.Server, n *node.Node, log *slog.Logger) {
	pb.RegisterRaftServer(s, &peerServer{n: n, log: log})
}

// RegisterClient serves the client API from n.
func RegisterClient(s *grpc.Server, n *node.Node) {
	pb.RegisterClientServer(s, &clientServer{n: n})
}

type peerServer struct {
	pb.UnimplementedRaftServer
	n   *node.Node
	log *slog.Logger
}

// Peer receives a peer's stream of messages. A malformed message ends the
// stream with an error; the sender reconnects.
func (s *peerServer) Peer(stream pb.Raft_PeerServer) error {
	for {
		pm, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return stream.SendAndClose(&pb.PeerAck{})
		}
		if err != nil {
			return err
		}
		m, err := fromPB(pm)
		if err != nil {
			s.log.Warn("bad peer message", "err", err)
			return status.Error(codes.InvalidArgument, err.Error())
		}
		if err := s.n.Step(stream.Context(), m); err != nil {
			return toStatus(s.n, stream.Context(), err)
		}
	}
}

type clientServer struct {
	pb.UnimplementedClientServer
	n *node.Node
}

func (s *clientServer) Append(ctx context.Context, req *pb.AppendRequest) (*pb.AppendResponse, error) {
	if len(req.GetData()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "data is empty")
	}
	e, err := s.n.Append(ctx, req.GetData())
	if err != nil {
		return nil, toStatus(s.n, ctx, err)
	}
	return &pb.AppendResponse{Index: e.Index, Term: e.Term, Hash: e.Hash[:]}, nil
}

func (s *clientServer) Read(ctx context.Context, _ *pb.ReadRequest) (*pb.ReadResponse, error) {
	r, err := s.n.Read(ctx)
	if err != nil {
		return nil, toStatus(s.n, ctx, err)
	}
	return &pb.ReadResponse{Length: r.Length, HeadHash: r.Head[:]}, nil
}

func (s *clientServer) Status(ctx context.Context, _ *pb.StatusRequest) (*pb.StatusResponse, error) {
	st, err := s.n.Status(ctx)
	if err != nil {
		return nil, toStatus(s.n, ctx, err)
	}
	return &pb.StatusResponse{
		Id: uint64(st.ID), Term: st.Term, State: st.State.String(), Leader: uint64(st.Leader),
		Commit: st.Commit, Applied: st.Applied, LastIndex: st.LastIndex,
		ChainRejects: uint64(st.ChainRejects), Length: st.Length, HeadHash: st.Head[:],
	}, nil
}

func (s *clientServer) Verify(ctx context.Context, _ *pb.VerifyRequest) (*pb.VerifyResponse, error) {
	v, err := s.n.Verify(ctx)
	if err != nil {
		return nil, toStatus(s.n, ctx, err)
	}
	resp := &pb.VerifyResponse{Checked: v.Checked}
	if v.Tampered != nil {
		resp.Tampered, resp.FirstBadIndex, resp.Reason = true, v.Tampered.Index, v.Tampered.Reason
	}
	return resp, nil
}

// toStatus maps node errors to gRPC codes the client can act on: a node that
// is not the leader is FAILED_PRECONDITION (try another), an overwritten write
// is ABORTED (retry; it did not happen), a stopped node is UNAVAILABLE.
func toStatus(n *node.Node, ctx context.Context, err error) error {
	switch {
	case errors.Is(err, node.ErrNotLeader):
		msg := "not the leader"
		// Best effort: name the leader we know of, to save the client a round.
		hint, serr := n.Status(ctx)
		if serr == nil && hint.Leader != 0 {
			msg = fmt.Sprintf("not the leader; leader is node %d", hint.Leader)
		}
		return status.Error(codes.FailedPrecondition, msg)
	case errors.Is(err, node.ErrOverwritten):
		return status.Error(codes.Aborted, err.Error())
	case errors.Is(err, node.ErrStopped):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	}
	return status.Error(codes.Internal, err.Error())
}

var _ node.Transport = (*Peers)(nil)
