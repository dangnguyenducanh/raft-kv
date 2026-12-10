package sim

// catchup scripts the snapshot scenario of the Raft paper's section 7: a
// follower is cut off, the rest of the cluster keeps committing and compacts
// its log past the point the follower reached, then the follower is
// reconnected. Its next index is now below every other node's snapshot, so
// the only way to catch up is InstallSnapshot.
//
//	wait for a leader, cut one follower off from everybody
//	wait until every other node has a snapshot beyond the follower's last index
//	reconnect; the run goes on, the final checks demand that the follower
//	installed a snapshot and that all key-value stores are identical
type catchup struct {
	f        *faults
	victim   *node
	lastIdx  uint64 // the victim's last log index when it was cut off
	cutAt    Time
	healed   bool
	ran      bool // the scenario really happened (see run below)
	wasAtCut int  // victim's SnapsInst when it was cut off (0 in a crash-free profile)
}

func (f *faults) catchupStart() {
	c := &catchup{f: f}
	f.cu = c
	s := f.s
	var poll func()
	poll = func() {
		if s.healed || s.stop || c.healed {
			return
		}
		c.poll()
		s.after(50*Millisecond, poll)
	}
	s.at(s.faultStart, poll)
}

func (c *catchup) cut(delta int) {
	side := make([]bool, len(c.f.s.nodes))
	side[c.victim.id-1] = true
	c.f.cutSides(side, delta)
}

func (c *catchup) poll() {
	s := c.f.s
	if c.victim == nil {
		l := c.f.leader()
		if l == nil || s.now < s.faultStart+time1s {
			return
		}
		for _, n := range s.nodes { // first follower after the leader, deterministic
			if n != l && n.up {
				c.victim = n
				break
			}
		}
		if c.victim == nil {
			return
		}
		c.lastIdx = c.victim.r.Status().LastIndex
		c.wasAtCut = c.victim.r.Status().SnapsInst
		c.cutAt = s.now
		s.stats.Partitions++
		s.mix("catchup-cut", c.victim.id, c.lastIdx, 0)
		c.cut(1)
		return
	}
	// every other node must have compacted beyond what the victim has, so the
	// leader that wins afterwards can only send a snapshot
	ready := true
	for _, n := range s.nodes {
		if n != c.victim && n.up && n.r.Status().SnapIndex <= c.lastIdx {
			ready = false
		}
	}
	if ready || s.now-c.cutAt > 20*Second {
		c.ran = ready
		c.healed = true
		s.mix("catchup-heal", c.victim.id, 0, 0)
		c.cut(-1)
	}
}

const time1s = Second

// finalCatchupCheck: the follower that was behind every snapshot must have
// installed at least one (SPEC M4 a).
func (f *faults) finalCatchupCheck() {
	c := f.cu
	if c == nil {
		return
	}
	s := f.s
	if !c.ran {
		return // not exercised (e.g. no compaction in this run): the test counts exercised runs
	}
	s.stats.CatchupRan = 1
	st := c.victim.r.Status()
	s.stats.CatchupInstalled = st.SnapsInst - c.wasAtCut
	if st.SnapsInst == c.wasAtCut {
		s.violate("SnapshotCatchUp", "node %d was cut off at index %d while all others compacted beyond it, yet it never installed a snapshot", c.victim.id, c.lastIdx)
	}
}
