package integration

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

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
