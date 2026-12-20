package transport

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strconv"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/tejalgoyal2/chainlog/node"
	"github.com/tejalgoyal2/chainlog/transport/pb"
)

// maxRecvMsgSize bounds one gRPC message. A leader batches up to 256 entries of
// up to node.MaxEntryData bytes into one AppendEntries, about 16 MiB, and the
// gRPC default of 4 MiB would reject a full batch of large entries.
const maxRecvMsgSize = 32 << 20

// NewServer returns a gRPC server configured for chainlog. Peers send
// keepalive pings every 10 s, so the policy must allow pings that frequent.
func NewServer() *grpc.Server {
	return grpc.NewServer(grpc.MaxRecvMsgSize(maxRecvMsgSize), grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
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
			return toStatus(stream.Context(), err)
		}
	}
}

// fetchBytes is roughly how much one Fetch response carries. Entries may be up
// to node.MaxEntryData each, so a count alone could not keep a response under
// the message limit.
const fetchBytes = 1 << 20

// Fetch streams the entries from req.FromIndex through req.ToIndex out of this
// node's audit store. It is served from the store, not from the Raft log, so it
// works for entries the log compacted long ago.
func (s *peerServer) Fetch(req *pb.FetchRequest, stream pb.Raft_FetchServer) error {
	ctx := stream.Context()
	from, to := req.GetFromIndex(), req.GetToIndex()
	if from == 0 || to < from {
		return status.Error(codes.InvalidArgument, "bad range")
	}
	for from <= to {
		ents, err := s.n.Entries(ctx, from, int(min(uint64(node.MaxEntriesPerRead), to-from+1)))
		if err != nil {
			return toStatus(ctx, err)
		}
		if len(ents) == 0 {
			return status.Error(codes.OutOfRange, "the store ends before the range does")
		}
		for len(ents) > 0 {
			size, k := 0, 0
			for k < len(ents) && (k == 0 || size+len(ents[k].Data) <= fetchBytes) {
				size += len(ents[k].Data) + 80
				k++
			}
			out := &pb.EntriesResponse{Entries: make([]*pb.Entry, k)}
			for i, e := range ents[:k] {
				out.Entries[i] = &pb.Entry{Index: e.Index, Term: e.Term, Data: e.Data, PrevHash: e.PrevHash[:], Hash: e.Hash[:]}
			}
			if err := stream.Send(out); err != nil {
				return err
			}
			from += uint64(k)
			ents = ents[k:]
		}
	}
	return nil
}

type clientServer struct {
	pb.UnimplementedClientServer
	n *node.Node
}

func (s *clientServer) Append(ctx context.Context, req *pb.AppendRequest) (*pb.AppendResponse, error) {
	if len(req.GetData()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "data is empty")
	}
	r, err := s.n.AppendOnce(ctx, req.GetClientId(), req.GetSeq(), req.GetData())
	if err != nil {
		return nil, toStatus(ctx, err)
	}
	e := r.Entry
	return &pb.AppendResponse{Index: e.Index, Term: e.Term, Hash: e.Hash[:], Duplicate: r.Duplicate}, nil
}

func (s *clientServer) Read(ctx context.Context, _ *pb.ReadRequest) (*pb.ReadResponse, error) {
	r, err := s.n.Read(ctx)
	if err != nil {
		return nil, toStatus(ctx, err)
	}
	return &pb.ReadResponse{Length: r.Length, HeadHash: r.Head[:]}, nil
}

func (s *clientServer) Status(ctx context.Context, _ *pb.StatusRequest) (*pb.StatusResponse, error) {
	st, err := s.n.Status(ctx)
	if err != nil {
		return nil, toStatus(ctx, err)
	}
	return &pb.StatusResponse{
		Id: uint64(st.ID), Term: st.Term, State: st.State.String(), Leader: uint64(st.Leader),
		Commit: st.Commit, Applied: st.Applied, LastIndex: st.LastIndex,
		ChainRejects: uint64(st.ChainRejects), Length: st.Length, HeadHash: st.Head[:],
		Duplicates: st.Duplicates,
		Snapshots:  st.Snapshots, Installed: st.Installed, InstallErrors: st.InstallErrors,
		SnapshotIndex: st.SnapshotIndex,
	}, nil
}

func (s *clientServer) Verify(ctx context.Context, _ *pb.VerifyRequest) (*pb.VerifyResponse, error) {
	v, err := s.n.Verify(ctx)
	if err != nil {
		return nil, toStatus(ctx, err)
	}
	resp := &pb.VerifyResponse{Checked: v.Checked}
	if v.Tampered != nil {
		resp.Tampered, resp.FirstBadIndex, resp.Reason = true, v.Tampered.Index, v.Tampered.Reason
	}
	return resp, nil
}

func (s *clientServer) Entries(ctx context.Context, req *pb.EntriesRequest) (*pb.EntriesResponse, error) {
	ents, err := s.n.Entries(ctx, req.GetFromIndex(), int(req.GetLimit()))
	if err != nil {
		return nil, toStatus(ctx, err)
	}
	out := &pb.EntriesResponse{Entries: make([]*pb.Entry, len(ents))}
	for i, e := range ents {
		out.Entries[i] = &pb.Entry{Index: e.Index, Term: e.Term, Data: e.Data, PrevHash: e.PrevHash[:], Hash: e.Hash[:]}
	}
	return out, nil
}

// LeaderHeader is the trailing metadata key on a not-leader error. Its value
// is the leader's node id in decimal, when this node knows it.
const LeaderHeader = "chainlog-leader"

// toStatus maps node errors to gRPC codes the client can act on: a node that
// is not the leader is FAILED_PRECONDITION (try another, using the leader id in
// the LeaderHeader trailer when there is one), an overwritten write is ABORTED
// (retry; it did not happen), a seq older than the client's latest is
// ALREADY_EXISTS, a stopped node is UNAVAILABLE.
func toStatus(ctx context.Context, err error) error {
	var nl *node.NotLeaderError
	switch {
	case errors.As(err, &nl):
		if nl.Leader != 0 {
			// Best effort: SetTrailer fails only when ctx is not a server call.
			_ = grpc.SetTrailer(ctx, metadata.Pairs(LeaderHeader, strconv.FormatUint(uint64(nl.Leader), 10)))
		}
		return status.Error(codes.FailedPrecondition, nl.Error())
	case errors.Is(err, node.ErrNotLeader):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, node.ErrOverwritten):
		return status.Error(codes.Aborted, err.Error())
	case errors.Is(err, node.ErrStaleSeq):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, node.ErrTooLarge):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, node.ErrStopped):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	}
	return status.Error(codes.Internal, err.Error())
}
