package sim

// disrupt measures what my Raft does *without* PreVote and CheckQuorum (SPEC
// D9, experiment E9): one follower is cut off from everybody for 10 s. It
// cannot win an election, but every timeout it starts a new one and raises its
// term. When the link comes back its first message carries that high term, and
// by the "all servers" rule of Figure 2 the healthy leader has to step down.
//
//	wait for a leader, cut one follower off (no other fault in the run)
//	10 s later reconnect, 5 s after that compare: same leader and term as
//	before, or not?
type disrupt struct {
	f          *faults
	victim     *node
	leaderID   uint64
	termBefore uint64
	victimTerm uint64
	ran        bool
}

func (f *faults) disruptStart() {
	d := &disrupt{f: f}
	f.dis = d
	s := f.s
	var poll func()
	poll = func() {
		if s.stop || d.victim != nil {
			return
		}
		l := f.leader()
		if l == nil || s.now < s.faultStart+time1s {
			s.after(50*Millisecond, poll)
			return
		}
		for _, n := range s.nodes { // first follower, deterministic
			if n != l && n.up {
				d.victim = n
				break
			}
		}
		d.leaderID, d.termBefore = l.id, l.r.Status().Term
		side := make([]bool, len(s.nodes))
		side[d.victim.id-1] = true
		s.stats.Partitions++
		s.mix("disrupt-cut", d.victim.id, d.termBefore, 0)
		f.cutSides(side, 1)
		s.after(10*Second, func() {
			d.victimTerm = d.victim.r.Status().Term
			s.mix("disrupt-heal", d.victim.id, d.victimTerm, 0)
			f.cutSides(side, -1)
			s.after(5*Second, d.measure)
		})
	}
	s.at(s.faultStart, poll)
}

func (d *disrupt) measure() {
	s := d.f.s
	var term uint64
	for _, n := range s.nodes {
		if n.up {
			term = max(term, n.r.Status().Term)
		}
	}
	l := d.f.leader()
	d.ran = true
	s.stats.DisruptRan = 1
	s.stats.DisruptVictimTerms = int(d.victimTerm - d.termBefore)
	s.stats.DisruptTermBump = int(term - d.termBefore)
	if l == nil || l.id != d.leaderID {
		s.stats.DisruptLeaderChanged = 1
	}
}
