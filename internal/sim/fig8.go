package sim

import (
	"encoding/binary"

	"github.com/dangnguyenducanh/raft-kv/internal/raft"
)

// fig8 scripts the interleaving of Figure 8 of the Raft paper with five nodes
// (L1 = S1, F = S2, O = {S3, S4, S5}); each phase waits for what it needs, so
// the timing differs per seed:
//
//	0 stable      wait for one leader L1 and agreeing terms
//	1 minority    cut L1 and F off from O; L1 appends E (old-term entry) and
//	              replicates it to F only
//	2 ghost       kill L1; the 3 nodes of O elect a leader G, which is killed
//	              the instant it wins, before its no-op leaves the node: G's
//	              disk now has an entry of a term that nobody else has
//	3 comeback    restart L1, reconnect it with F and one node of O; it wins a
//	              new election and sends E to the third node (one entry per
//	              message, so E is acknowledged before L1's own no-op)
//	4 crash       kill L1 as soon as its commit index covers E
//	5 return      heal, restart everybody; G tries to win with its ghost entry
//
// A leader that commits E by counting replicas (mutant M3) has E committed on
// {L1, F, O1}; if G then wins it overwrites a committed entry. The correct
// rule waits until L1's no-op is on a majority too, so G cannot get a vote.
type fig8 struct {
	f   *faults
	s   *Sim
	rnd func(n int) int

	phase   int
	since   Time
	round   int
	l1, fol *node
	o       []*node // the three others
	g       *node   // ghost leader
	o1      *node   // the node of O that joins L1 and F
	idxE    uint64
	sentE   bool
}

func (f *faults) fig8Start() {
	x := &fig8{f: f, s: f.s, rnd: f.rnd.IntN}
	f.fig8 = x
	var poll func()
	poll = func() {
		if f.s.healed || f.s.stop || f.s.now >= f.s.faultEnd {
			return
		}
		x.poll()
		f.s.after(2*Millisecond, poll)
	}
	f.s.at(f.s.faultStart, poll)
}

func (x *fig8) setPhase(p int) { x.phase, x.since = p, x.s.now }

func (x *fig8) cut(a, b *node, delta int) {
	x.s.net.cut(int(a.id-1), int(b.id-1), delta)
	x.s.net.cut(int(b.id-1), int(a.id-1), delta)
}

// reset heals every link and restarts every node: a round ended or was abandoned.
func (x *fig8) reset() {
	s := x.s
	for i := range s.net.blocked {
		for j := range s.net.blocked[i] {
			s.net.blocked[i][j] = 0
		}
	}
	for _, n := range s.nodes {
		if !n.up {
			s.restartNode(n)
		}
	}
	x.setPhase(0)
}

func (x *fig8) poll() {
	s := x.s
	switch x.phase {
	case 0:
		if s.now-x.since < 2*Second {
			return
		}
		var l *node
		for _, n := range s.nodes {
			if !n.up {
				return
			}
			if n.r.Status().Role == raft.Leader {
				if l != nil {
					return
				}
				l = n
			}
		}
		if l == nil {
			return
		}
		t := l.r.Status().Term
		for _, n := range s.nodes {
			if n.r.Status().Term != t || n.syncing {
				return
			}
		}
		x.round++
		s.stats.Partitions++
		x.l1, x.o, x.g, x.o1 = l, nil, nil, nil
		var others []*node
		for _, n := range s.nodes {
			if n != l {
				others = append(others, n)
			}
		}
		k := x.rnd(len(others))
		x.fol = others[k]
		for i, n := range others {
			if i != k {
				x.o = append(x.o, n)
			}
		}
		for _, o := range x.o {
			x.cut(l, o, 1)
			x.cut(x.fol, o, 1)
		}
		data := make([]byte, 16)
		binary.BigEndian.PutUint64(data, cmdID(0xF8, uint64(x.round)))
		x.idxE = 0
		l.event(func() {
			if idx, _, ok := l.r.Propose(data); ok {
				x.idxE = idx
			}
		})
		s.mix("fig8", l.id, uint64(x.round), 1)
		x.setPhase(1)
	case 1:
		if x.idxE != 0 && x.fol.up && !x.fol.syncing && x.fol.r.Status().LastIndex >= x.idxE {
			s.mix("fig8", x.l1.id, 0, 2)
			s.crashNode(x.l1, false)
			x.setPhase(2)
		} else if s.now-x.since > 3*Second {
			x.reset()
		}
	case 2:
		if s.now-x.since > 4*Second { // O never elected a leader
			x.reset()
		}
	case 3:
		if s.now-x.since > 8*Second { // L1 never won again
			x.reset()
		}
	case 4:
		if s.now-x.since > 4*Second {
			x.reset()
		}
	case 5:
		if s.now-x.since > 500*Millisecond {
			x.reset()
		}
	}
}

// leaderElected is called by the checker the moment a node wins an election.
func (x *fig8) leaderElected(n *node) {
	s := x.s
	if s.healed {
		return
	}
	switch x.phase {
	case 2:
		for _, o := range x.o {
			if o == n {
				x.g = n
				x.setPhase(-1) // already handled: avoid a second trigger
				n.store.PreserveOnCrash = true
				s.after(0, func() {
					if s.healed {
						return
					}
					s.mix("fig8", n.id, 0, 3)
					s.crashNode(n, false)
					// phase 3: bring L1 back and let it meet F and one node of O
					for _, o := range x.o {
						if o != x.g {
							x.o1 = o
							break
						}
					}
					x.cut(x.l1, x.o1, -1)
					x.cut(x.fol, x.o1, -1)
					s.restartNode(x.l1)
					x.setPhase(3)
				})
				return
			}
		}
	case 3:
		if n == x.l1 {
			x.setPhase(4)
		}
	}
}

// leaderCommitted is called when a leader's commit index advanced.
func (x *fig8) leaderCommitted(n *node, commit uint64) {
	if x.s.healed || x.phase != 4 || n != x.l1 || commit < x.idxE {
		return
	}
	s := x.s
	x.setPhase(5)
	s.stats.Fig8Rounds++
	s.after(0, func() {
		if s.healed {
			return
		}
		s.mix("fig8", n.id, commit, 4)
		s.crashNode(n, false)
		// phase 5: heal everything and let the ghost leader try
		for i := range s.net.blocked {
			for j := range s.net.blocked[i] {
				s.net.blocked[i][j] = 0
			}
		}
		for _, m := range s.nodes {
			if !m.up {
				s.restartNode(m)
			}
		}
	})
}
