package integration

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/tejalgoyal2/chainlog/node"
	"github.com/tejalgoyal2/chainlog/transport"
	"github.com/tejalgoyal2/chainlog/transport/pb"
)

// TestReplicationAndFailover is the end-to-end story: 100 appends reach every
// node with identical hashes, the leader dies, a new one is elected and takes
// writes, and the old node comes back and catches up.
func TestReplicationAndFailover(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c := newCluster(t, 3)

	for i := 0; i < 100; i++ {
		if _, err := c.append(ctx, []byte(fmt.Sprintf("event-%03d", i))); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	// The elected leader's no-op occupies index 1, so 100 appends is 101 entries.
	const first = 101
	if err := c.converge(ctx, first); err != nil {
		t.Fatal(err)
	}
	c.verifyAll(ctx, t)

	old, err := c.leaderMember(ctx)
	if err != nil {
		t.Fatal(err)
	}
	c.stop(t, old)

	for i := 0; i < 50; i++ {
		if _, err := c.append(ctx, []byte(fmt.Sprintf("after-failover-%03d", i))); err != nil {
			t.Fatalf("append after failover %d: %v", i, err)
		}
	}
	next, err := c.leaderMember(ctx)
	if err != nil || next == old {
		t.Fatalf("new leader = %v, %v", next, err)
	}
	// 50 more entries plus the new leader's no-op.
	if err := c.converge(ctx, first+50+1); err != nil {
		t.Fatal(err)
	}

	c.start(t, old)
	if err := c.converge(ctx, first+50+1); err != nil {
		t.Fatalf("old leader did not catch up: %v", err)
	}
	c.verifyAll(ctx, t)
}

// TestRestartFromDisk stops all three nodes, starts them again from their
// directories, and checks that the log and its hashes come back unchanged and
// that the cluster takes writes afterwards.
//
// A restarted cluster elects a leader, and the leader appends a no-op, so the
// log grows by one entry after the restart. The test therefore compares the
// first entries of the log, which is where a lost or altered record would show.
func TestRestartFromDisk(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c := newCluster(t, 3)

	const writes = 200
	for i := 0; i < writes; i++ {
		if _, err := c.append(ctx, []byte(fmt.Sprintf("event-%03d", i))); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	const want = writes + 1 // plus the leader's no-op at index 1
	if err := c.converge(ctx, want); err != nil {
		t.Fatal(err)
	}
	head, err := c.members[0].client.Status(ctx, &pb.StatusRequest{})
	if err != nil {
		t.Fatal(err)
	}

	c.stopAll(t)
	before := c.readDisks(t)
	for i, ents := range before {
		if len(ents) < want {
			t.Fatalf("node %d has %d entries on disk, want at least %d", i+1, len(ents), want)
		}
		if i > 0 && !reflect.DeepEqual(ents[:want], before[0][:want]) {
			t.Fatalf("node %d's log differs from node 1 on disk", i+1)
		}
	}
	if got := before[0][want-1].Hash[:]; !bytes.Equal(got, head.HeadHash) {
		t.Fatalf("head on disk %x, head reported before the stop %x", got, head.HeadHash)
	}

	c.startAll(t)
	if err := c.converge(ctx, want); err != nil {
		t.Fatalf("after restart: %v", err)
	}
	if _, err := c.append(ctx, []byte("after-restart")); err != nil {
		t.Fatalf("append after restart: %v", err)
	}
	c.verifyAll(ctx, t)

	c.stopAll(t)
	for i, ents := range c.readDisks(t) {
		if len(ents) < want+1 {
			t.Fatalf("node %d has %d entries after restart, want at least %d", i+1, len(ents), want+1)
		}
		if !reflect.DeepEqual(ents[:want], before[0][:want]) {
			t.Fatalf("node %d: the log changed across the restart", i+1)
		}
	}
}

// TestReadOverGRPC checks the client-visible read path: the leader answers
// linearizably, and a follower refuses and names the leader in a trailer.
func TestReadOverGRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c := newCluster(t, 3)
	var last *pb.AppendResponse
	for i := 0; i < 10; i++ {
		var err error
		if last, err = c.append(ctx, []byte(fmt.Sprintf("event-%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	lead, err := c.leaderMember(ctx)
	if err != nil {
		t.Fatal(err)
	}
	r, err := lead.client.Read(ctx, &pb.ReadRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if r.Length < last.Index {
		t.Fatalf("read length %d is behind the last acknowledged index %d", r.Length, last.Index)
	}
	for _, m := range c.members {
		if m == lead {
			continue
		}
		var trailer metadata.MD
		_, err := m.client.Read(ctx, &pb.ReadRequest{}, grpc.Trailer(&trailer))
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("follower %d read: %v, want FailedPrecondition", m.id, err)
		}
		if got := trailer.Get(transport.LeaderHeader); len(got) != 1 || got[0] != fmt.Sprint(uint64(lead.id)) {
			t.Fatalf("follower %d leader hint = %v, want %d", m.id, got, lead.id)
		}
	}
}

// TestRetriedAppendDoesNotDuplicate sends the same (client id, seq) again, as a
// client does after a timeout, and checks the cluster answers with the
// original entry and does not grow its log, including after a full restart
// that rebuilds the session table from disk.
func TestRetriedAppendDoesNotDuplicate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c := newCluster(t, 3)

	req := func(seq uint64, data string) *pb.AppendRequest {
		return &pb.AppendRequest{Data: []byte(data), ClientId: 77, Seq: seq}
	}
	first, err := c.appendReq(ctx, req(1, "transfer 10"))
	if err != nil || first.Duplicate {
		t.Fatalf("first append: %+v, %v", first, err)
	}
	retry, err := c.appendReq(ctx, req(1, "transfer 10"))
	if err != nil {
		t.Fatal(err)
	}
	if !retry.Duplicate || retry.Index != first.Index || !bytes.Equal(retry.Hash, first.Hash) {
		t.Fatalf("retry = %+v, want the original %+v", retry, first)
	}
	second, err := c.appendReq(ctx, req(2, "transfer 20"))
	if err != nil || second.Duplicate || second.Index != first.Index+1 {
		t.Fatalf("second append: %+v, %v", second, err)
	}
	if err := c.converge(ctx, second.Index); err != nil {
		t.Fatal(err)
	}

	c.stopAll(t)
	c.startAll(t)
	// A restarted node applies its log again only once a leader's no-op
	// commits. A retry that arrived before that would reach the log and be
	// marked when applied; wait, so this checks the common path.
	if err := c.converge(ctx, second.Index); err != nil {
		t.Fatal(err)
	}
	again, err := c.appendReq(ctx, req(2, "transfer 20"))
	if err != nil {
		t.Fatal(err)
	}
	if !again.Duplicate || again.Index != second.Index || !bytes.Equal(again.Hash, second.Hash) {
		t.Fatalf("retry after restart = %+v, want the original %+v", again, second)
	}
	for _, m := range c.members {
		st, err := c.status(ctx, m)
		if err != nil {
			t.Fatal(err)
		}
		if st.Duplicates != 0 {
			t.Fatalf("node %d counts %d duplicates; retries after the original applied should not reach the log", m.id, st.Duplicates)
		}
	}
	c.verifyAll(ctx, t)
}

// TestEntriesMatchAcrossNodes checks the Entries call a checker relies on: every
// node returns the same entries, paging works, and each entry carries the
// client id and sequence number it was appended with.
func TestEntriesMatchAcrossNodes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c := newCluster(t, 3)

	var last uint64
	for seq := uint64(1); seq <= 10; seq++ {
		r, err := c.appendReq(ctx, &pb.AppendRequest{Data: []byte("e"), ClientId: 5, Seq: seq})
		if err != nil {
			t.Fatal(err)
		}
		last = r.Index
	}
	if err := c.converge(ctx, last); err != nil {
		t.Fatal(err)
	}
	var want []*pb.Entry
	for i, m := range c.members {
		var got []*pb.Entry
		for from := uint64(1); ; {
			r, err := m.client.Entries(ctx, &pb.EntriesRequest{FromIndex: from, Limit: 4})
			if err != nil {
				t.Fatal(err)
			}
			if len(r.Entries) == 0 {
				break
			}
			got = append(got, r.Entries...)
			from = r.Entries[len(r.Entries)-1].Index + 1
		}
		if uint64(len(got)) != last {
			t.Fatalf("node %d returned %d entries, want %d", m.id, len(got), last)
		}
		if i == 0 {
			want = got
			continue
		}
		for j := range got {
			if got[j].Index != want[j].Index || !bytes.Equal(got[j].Hash, want[j].Hash) {
				t.Fatalf("node %d differs from node 1 at entry %d", m.id, j+1)
			}
		}
	}
	seen := 0
	for _, e := range want {
		if client, seq, data, ok := node.DecodePayload(e.Data); ok && client == 5 {
			seen++
			if seq != uint64(seen) || string(data) != "e" {
				t.Fatalf("entry %d decodes to seq %d data %q", e.Index, seq, data)
			}
		}
	}
	if seen != 10 {
		t.Fatalf("found %d client entries, want 10", seen)
	}
}

// TestSnapshotsOverGRPC runs the whole snapshot path on real nodes over real
// gRPC: a node is down while the others write far past their compaction point,
// then rejoins and must catch up through InstallSnapshot, fetching only the
// entries it lacks from the leader's store. Every node must end with the same
// complete log, and a restart of the whole cluster must resume from the stores.
func TestSnapshotsOverGRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	c := newClusterWith(t, 3, 20)
	for i := 0; i < 10; i++ {
		if _, err := c.append(ctx, []byte(fmt.Sprintf("before-%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	victim := c.members[2]
	c.stop(t, victim)
	const writes = 300
	var last uint64
	for i := 0; i < writes; i++ {
		r, err := c.append(ctx, []byte(fmt.Sprintf("away-%03d", i)))
		if err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
		last = r.Index
	}
	c.start(t, victim)
	if err := c.converge(ctx, last); err != nil {
		t.Fatal(err)
	}
	st, err := c.status(ctx, victim)
	if err != nil {
		t.Fatal(err)
	}
	if st.Installed == 0 || st.InstallErrors != 0 {
		t.Fatalf("the rejoined node installed %d snapshots with %d errors; it should have caught up through one", st.Installed, st.InstallErrors)
	}
	lead, err := c.leaderMember(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if ls, _ := c.status(ctx, lead); ls.Snapshots == 0 || ls.SnapshotIndex == 0 {
		t.Fatalf("the leader never compacted: %+v", ls)
	}
	c.verifyAll(ctx, t)
	readAll := func(m *member) []*pb.Entry {
		var out []*pb.Entry
		for from := uint64(1); ; {
			r, err := m.client.Entries(ctx, &pb.EntriesRequest{FromIndex: from, Limit: 500})
			if err != nil {
				t.Fatal(err)
			}
			if len(r.Entries) == 0 {
				return out
			}
			out = append(out, r.Entries...)
			from = r.Entries[len(r.Entries)-1].Index + 1
		}
	}
	ref := readAll(lead)
	for _, m := range c.members {
		got := readAll(m)
		if len(got) < int(last) {
			t.Fatalf("node %d serves %d entries, want at least %d", m.id, len(got), last)
		}
		for i := 0; i < int(last); i++ {
			if got[i].Index != ref[i].Index || !bytes.Equal(got[i].Hash, ref[i].Hash) || !bytes.Equal(got[i].Data, ref[i].Data) {
				t.Fatalf("node %d differs from the leader at index %d", m.id, i+1)
			}
		}
	}

	c.stopAll(t)
	c.startAll(t)
	if err := c.converge(ctx, last); err != nil {
		t.Fatalf("after restarting every node: %v", err)
	}
	if _, err := c.append(ctx, []byte("after-restart")); err != nil {
		t.Fatal(err)
	}
	c.verifyAll(ctx, t)
}
