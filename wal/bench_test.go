package wal

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"
	"time"

	"github.com/tejalgoyal2/chainlog/raft"
)

// BenchmarkSave measures Save with fsync on: one batch per call, appended at
// the tail. Batches are built before the clock starts for each call. It
// reports entries/s over the time spent inside Save, and the p50 and p99
// latency of a single Save. ns/op is the mean Save latency.
//
//	go test ./wal -run xxx -bench Save -benchtime 2000x
func BenchmarkSave(b *testing.B) {
	for _, size := range []int{128, 1024} {
		for _, batch := range []int{1, 64} {
			b.Run(fmt.Sprintf("entries=%d/payload=%dB", batch, size), func(b *testing.B) {
				l, _, err := Open(b.TempDir())
				if err != nil {
					b.Fatal(err)
				}
				defer l.Close()
				rng := rand.New(rand.NewSource(1))
				data := make([]byte, size)
				rng.Read(data)

				var prev raft.Hash
				var next uint64 = 1
				lat := make([]time.Duration, 0, b.N)
				b.ResetTimer()
				var inSave time.Duration
				for i := 0; i < b.N; i++ {
					b.StopTimer()
					ents := make([]raft.Entry, batch)
					for j := range ents {
						ents[j] = raft.NewEntry(prev, 1, next, data)
						prev = ents[j].Hash
						next++
					}
					b.StartTimer()
					start := time.Now()
					if err := l.Save(nil, ents); err != nil {
						b.Fatal(err)
					}
					d := time.Since(start)
					lat = append(lat, d)
					inSave += d
				}
				b.StopTimer()
				slices.Sort(lat)
				b.ReportMetric(float64(b.N*batch)/inSave.Seconds(), "entries/s")
				b.ReportMetric(float64(lat[len(lat)/2].Microseconds())/1000, "p50-ms")
				b.ReportMetric(float64(lat[len(lat)*99/100].Microseconds())/1000, "p99-ms")
			})
		}
	}
}
