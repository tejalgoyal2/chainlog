package sim

import "github.com/tejalgoyal2/chainlog/raft"

// onClient submits the next command (or retries a rejected one) to the node the
// client believes is the leader. A command counts as acknowledged only once it
// is applied, which is to say committed.
func (c *cluster) onClient() {
	if !c.clientOn || c.now >= c.stopAt {
		return
	}
	defer func() {
		c.push(event{at: c.now + Time(c.clientRng.Range(20, 80)), kind: evClient})
	}()

	if c.pending == 0 {
		c.cmds = append(c.cmds, cmdState{submitted: true})
		c.pending, c.tries = uint64(len(c.cmds)), 0
		c.stats.CommandsSent++
	}
	target := c.hint
	if target < 0 || c.clientRng.Chance(150) {
		target = c.clientRng.Intn(len(c.nodes))
	}
	n := c.nodes[target]
	c.tries++
	accepted := false
	if n.up {
		idx, term, err := n.node.Propose(makeCmd(c.pending, c.clientRng.Intn(13)))
		switch err {
		case nil:
			accepted = true
			c.maybeCrashSoon(target, c.crashOnProposePM, 15, 0)
			c.hint = target
			c.tr.printf(c.now, "client cmd=%d -> n%d index=%d term=%d", c.pending, n.id, idx, term)
			c.settle(target)
		default:
			if l := n.node.Status().Leader; l != 0 {
				c.hint = int(l) - 1
			} else {
				c.hint = -1
			}
		}
	} else {
		c.hint = -1
	}
	if accepted || c.tries >= 8 {
		c.pending = 0 // an unacknowledged command may be lost; only acked ones are promised
	}
}

// onChaos applies one random fault and schedules the next.
func (c *cluster) onChaos() {
	if c.healed {
		return
	}
	r := c.chaosRng
	n := len(c.nodes)
	switch p := r.Intn(100); {
	case p < 12:
		c.net.healLinks()
		c.tr.printf(c.now, "chaos heal-links")
	case p < 28: // symmetric split into two groups
		order := make([]int, n)
		for i := range order {
			order[i] = i
		}
		r.Shuffle(order)
		k := r.Range(1, n-1)
		group := make([]int, n)
		for _, i := range order[k:] {
			group[i] = 1
		}
		c.net.healLinks()
		for a := 0; a < n; a++ {
			for b := 0; b < n; b++ {
				if group[a] != group[b] {
					c.net.blocked[a][b] = true
				}
			}
		}
		c.stats.Partitions++
		c.tr.printf(c.now, "chaos partition minority=%v", order[:k])
	case p < 38: // cut one node off in both directions
		x := r.Intn(n)
		c.net.healLinks()
		for o := 0; o < n; o++ {
			if o != x {
				c.net.blocked[x][o], c.net.blocked[o][x] = true, true
			}
		}
		c.stats.Partitions++
		c.tr.printf(c.now, "chaos isolate n%d", x+1)
	case p < 52: // asymmetric: some directed links only
		for k := r.Range(1, n); k > 0; k-- {
			a, b := r.Intn(n), r.Intn(n)
			if a != b {
				c.net.blocked[a][b] = true
				c.tr.printf(c.now, "chaos block n%d->n%d", a+1, b+1)
			}
		}
		c.stats.Partitions++
	case p < 62: // a node that can talk but not listen, or listen but not talk
		x := r.Intn(n)
		deaf := r.Chance(500)
		for o := 0; o < n; o++ {
			if o == x {
				continue
			}
			if deaf {
				c.net.blocked[o][x] = true
			} else {
				c.net.blocked[x][o] = true
			}
		}
		c.stats.Partitions++
		c.tr.printf(c.now, "chaos one-way n%d deaf=%v", x+1, deaf)
	case p < 82:
		c.crash(c.crashTarget(), 0)
	default:
		drops := [...]int{0, 20, 50, 100, 200, 300}
		dups := [...]int{0, 20, 60, 120}
		spikes := [...]int{0, 20, 100}
		c.net.dropPM = drops[r.Intn(len(drops))]
		c.net.dupPM = dups[r.Intn(len(dups))]
		c.net.spikePM = spikes[r.Intn(len(spikes))]
		points := [...]int{0, 0, 100, 400}
		c.crashOnVotePM = points[r.Intn(len(points))]
		c.crashOnProposePM = points[r.Intn(len(points))]
		c.tr.printf(c.now, "chaos noise drop=%d dup=%d spike=%d crash-on-vote=%d crash-on-propose=%d",
			c.net.dropPM, c.net.dupPM, c.net.spikePM, c.crashOnVotePM, c.crashOnProposePM)
	}
	c.push(event{at: c.now + Time(r.Range(100, 1500)), kind: evChaos})
}

// crashTarget picks whom to kill. Half the time it aims where crashes hurt
// most, since a uniformly random victim rarely lands inside the narrow windows
// that matter: the current leader, or a node that granted a vote a moment ago.
func (c *cluster) crashTarget() int {
	r := c.chaosRng
	switch k := r.Intn(10); {
	case k < 3:
		for i, n := range c.nodes {
			if n.up && n.isLeader {
				return i
			}
		}
	case k < 5:
		best, bestAt := -1, Time(-1)
		for i, n := range c.nodes {
			if n.up && n.votedAt > bestAt && c.now-n.votedAt < 150 {
				best, bestAt = i, n.votedAt
			}
		}
		if best >= 0 {
			return best
		}
	}
	return r.Intn(len(c.nodes))
}

// maybeCrashSoon schedules a crash of node i within maxDelay ms, with the given
// probability. The crash is a separate event, so it lands between steps and the
// node loses exactly what it had not persisted.
func (c *cluster) maybeCrashSoon(i, permille, maxDelay, down int) {
	if c.healed || !c.chaosRng.Chance(permille) {
		return
	}
	n := c.nodes[i]
	c.push(event{at: c.now + Time(c.chaosRng.Range(0, maxDelay)), kind: evCrash, node: i, epoch: n.epoch, arg: down})
}

// crash kills node i: its memory is gone, only hs and log survive.
func (c *cluster) crash(i, downFor int) {
	n := c.nodes[i]
	if !n.up {
		return
	}
	n.up, n.node = false, nil
	n.epoch++ // invalidate its pending tick
	c.stats.Crashes++
	c.tr.printf(c.now, "chaos crash n%d (log=%d term=%d)", n.id, len(n.log), n.hs.Term)
	down := downFor
	if down == 0 {
		down = c.chaosRng.Range(100, 3000)
		if c.chaosRng.Chance(300) {
			down = c.chaosRng.Range(10, 120) // a quick reboot
		}
	} else {
		down = c.chaosRng.Range(1, down) // a crash-and-instant-restart
	}
	c.push(event{at: c.now + Time(down), kind: evRestart, node: i, epoch: n.epoch})
}

func (c *cluster) restart(i int) {
	c.tr.printf(c.now, "restart n%d (log=%d term=%d)", c.nodes[i].id, len(c.nodes[i].log), c.nodes[i].hs.Term)
	c.startNode(i)
}

// onHeal ends the fault phase: links are repaired, message faults stop and
// every crashed node comes back. From here the cluster must converge.
func (c *cluster) onHeal() {
	c.healed = true
	c.net.healLinks()
	c.net.calm()
	c.tr.printf(c.now, "HEAL")
	for i, n := range c.nodes {
		if !n.up {
			c.restart(i)
		}
	}
	c.push(event{at: c.now + 250, kind: evCheck})
}

// onCheck polls for convergence once clients have stopped. It returns true when
// the run is over.
func (c *cluster) onCheck() bool {
	if c.now >= c.stopAt+500 && c.converged() {
		c.tr.printf(c.now, "CONVERGED")
		return true
	}
	if c.now >= c.deadline {
		c.fail(InvLiveness, "cluster did not converge within %dms of healing: %s", c.cfg.SettleFor, c.describe())
		return true
	}
	c.push(event{at: c.now + 250, kind: evCheck})
	return false
}

// converged: exactly one leader, every node up and applied through the leader's
// whole log, and all applied states identical.
func (c *cluster) converged() bool {
	var leader *simNode
	for _, n := range c.nodes {
		if !n.up {
			return false
		}
		if n.node.Status().State == raft.Leader {
			if leader != nil {
				return false
			}
			leader = n
		}
	}
	if leader == nil {
		return false
	}
	want := leader.node.Status().LastIndex
	for _, n := range c.nodes {
		if n.applied != want || n.tip != leader.tip {
			return false
		}
	}
	return true
}

func (c *cluster) describe() string {
	s := ""
	for _, n := range c.nodes {
		if !n.up {
			s += " n" + itoa(int(n.id)) + "=down"
			continue
		}
		st := n.node.Status()
		s += " n" + itoa(int(n.id)) + "={" + st.State.String() + " term=" + itoa(int(st.Term)) +
			" last=" + itoa(int(st.LastIndex)) + " commit=" + itoa(int(st.Commit)) + " applied=" + itoa(int(n.applied)) + "}"
	}
	return s
}

func itoa(v int) string {
	if v == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for v > 0 {
		i--
		b[i] = byte('0' + v%10)
		v /= 10
	}
	return string(b[i:])
}

// finalChecks run once the cluster has converged: the end-to-end promises.
func (c *cluster) finalChecks() {
	logs := c.diskLogs()
	c.failV(checkLogsFull(logs))
	// No lost acknowledged writes: everything the clients were told is
	// committed must now be applied on every node.
	for id, cs := range c.cmds {
		if !cs.acked {
			continue
		}
		for _, n := range c.nodes {
			if uint64(len(n.has)) <= uint64(id+1) || !n.has[id+1] {
				c.fail(InvNoLostWrites, "command %d was acknowledged but node %d never applied it", id+1, n.id)
				return
			}
		}
	}
	// A cluster that converged but made no progress would pass vacuously.
	if c.stats.CommandsAcked == 0 {
		c.fail(InvLiveness, "no command was ever acknowledged")
	}
}

// tamper corrupts node i's persisted log behind raft's back (a bit flip on disk,
// or an attacker with file access) and reboots the node. The node must notice
// when it reads the log back.
func (c *cluster) tamper(i int) {
	n := c.nodes[i]
	if len(n.log) == 0 {
		return
	}
	mid := len(n.log) / 2
	bad := n.log[mid]
	bad.Data = append([]byte{0xFF}, bad.Data...) // a new slice: other nodes share the old one
	n.log[mid] = bad
	c.tr.printf(c.now, "TAMPER n%d index=%d", n.id, bad.Index)
	if n.up {
		c.crash(i, 50)
	}
}
