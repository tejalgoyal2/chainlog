package integration

import (
	"context"
	"fmt"
	"testing"
	"time"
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
