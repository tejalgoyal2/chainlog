package wal

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/tejalgoyal2/chainlog/raft"
)

// TestRandomSavesMatchTheModel drives a Log with random Save sequences (tail
// appends, suffix replacements that reach back across segments, hard-state
// updates and reopens) and compares what Open returns with an in-memory model.
func TestRandomSavesMatchTheModel(t *testing.T) {
	for seed := int64(1); seed <= 60; seed++ {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			rng := rand.New(rand.NewSource(seed))
			segSize := int64(150 + rng.Intn(1500))
			dir := t.TempDir()
			l, _ := mustOpen(t, dir, testOpts(segSize))
			var m model
			term := uint64(1)

			for op := 0; op < 150; op++ {
				switch r := rng.Intn(10); {
				case r < 4: // append at the tail
					ents := chain(m.ents, term, 1+rng.Intn(5), rng.Intn(120), rng)
					mustSave(t, l, nil, ents)
					m.save(nil, ents)
				case r < 6: // replace a suffix, possibly the whole log
					from := rng.Intn(len(m.ents) + 1)
					term++
					ents := chain(m.ents[:from], term, 1+rng.Intn(4), rng.Intn(120), rng)
					hs := &raft.HardState{Term: term, VotedFor: raft.ID(rng.Intn(4))}
					mustSave(t, l, hs, ents)
					m.save(hs, ents)
				case r < 8: // hard state alone, or an empty Save
					if rng.Intn(4) == 0 {
						mustSave(t, l, nil, nil)
						break
					}
					term += uint64(rng.Intn(2))
					hs := &raft.HardState{Term: term, VotedFor: raft.ID(rng.Intn(4))}
					mustSave(t, l, hs, nil)
					m.save(hs, nil)
				default: // restart
					if err := l.Close(); err != nil {
						t.Fatal(err)
					}
					var rs raft.Restored
					l, rs = mustOpen(t, dir, testOpts(segSize))
					if !sameState(rs, m) {
						t.Fatalf("op %d: reopened with %d entries, hs %+v; model has %d, hs %+v",
							op, len(rs.Entries), rs.HardState, len(m.ents), m.hs)
					}
				}
			}
			l.Close()
			l, rs := mustOpen(t, dir, testOpts(segSize))
			defer l.Close()
			if !sameState(rs, m) {
				t.Fatalf("final state differs: %d entries, model %d", len(rs.Entries), len(m.ents))
			}
		})
	}
}
