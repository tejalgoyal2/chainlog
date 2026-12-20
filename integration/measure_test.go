package integration

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"
)

// TestMeasure prints failover and throughput numbers. It is skipped unless
// CHAINLOG_MEASURE=1, because it takes a minute and its output depends on the
// machine:
//
//	CHAINLOG_MEASURE=1 go test -run TestMeasure -v -count=1 ./integration/
//
// Run it without -race for numbers worth quoting. Everything is one process on
// loopback, and each node writes a real write-ahead log with full fsync in a
// temporary directory, so the numbers include the disk of the machine it runs
// on.
func TestMeasure(t *testing.T) {
	if os.Getenv("CHAINLOG_MEASURE") != "1" {
		t.Skip("set CHAINLOG_MEASURE=1 to run")
	}
	t.Logf("machine: %s/%s, %d CPUs, %s", runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), runtime.Version())
	t.Logf("tick %v, election %d ticks (timeout %v to %v), heartbeat %d ticks",
		tick, electionTicks, electionTicks*tick, 2*electionTicks*tick, heartbeatTicks)

	if os.Getenv("CHAINLOG_SKIP_FAILOVER") == "" {
		measureFailover(t, 30)
	}
	for _, clients := range []int{1, 16, 64} {
		measureThroughput(t, clients, 5*time.Second)
	}
}

// measureFailover stops the leader and times how long until an append succeeds,
// then restarts it so the next run starts from a full cluster.
func measureFailover(t *testing.T, runs int) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	c := newCluster(t, 3)
	if _, err := c.append(ctx, []byte("warmup")); err != nil {
		t.Fatal(err)
	}
	var times []time.Duration
	for i := 0; i < runs; i++ {
		old, err := c.leaderMember(ctx)
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		c.stop(t, old)
		if _, err := c.append(ctx, []byte(fmt.Sprintf("failover-%d", i))); err != nil {
			t.Fatal(err)
		}
		times = append(times, time.Since(start))
		c.start(t, old)
		// Let the old node rejoin before the next kill, or two of three
		// nodes would be down.
		time.Sleep(500 * time.Millisecond)
	}
	sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
	t.Logf("failover, leader stop to first successful append, %d runs: p50 %v  p99 %v  min %v  max %v",
		runs, pct(times, 50), pct(times, 99), times[0], times[len(times)-1])
}

func measureThroughput(t *testing.T, clients int, dur time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	c := newCluster(t, 3)
	if _, err := c.append(ctx, []byte("warmup")); err != nil {
		t.Fatal(err)
	}
	payload := make([]byte, 128)

	var mu sync.Mutex
	var lats []time.Duration
	var wg sync.WaitGroup
	end := time.Now().Add(dur)
	begin := time.Now()
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var mine []time.Duration
			for time.Now().Before(end) {
				s := time.Now()
				if _, err := c.append(ctx, payload); err != nil {
					t.Error(err)
					return
				}
				mine = append(mine, time.Since(s))
			}
			mu.Lock()
			lats = append(lats, mine...)
			mu.Unlock()
		}()
	}
	wg.Wait()
	elapsed := time.Since(begin)
	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	t.Logf("append, %d client(s), 128-byte payload, %v: %d appends, %.0f/s, latency p50 %v  p99 %v",
		clients, dur, len(lats), float64(len(lats))/elapsed.Seconds(), pct(lats, 50), pct(lats, 99))
}

// pct returns the p-th percentile of sorted durations by nearest rank.
func pct(sorted []time.Duration, p int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := (len(sorted)*p + 99) / 100
	if i < 1 {
		i = 1
	}
	return sorted[i-1]
}
