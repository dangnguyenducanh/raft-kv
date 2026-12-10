package sim

import (
	"math/rand/v2"

	"github.com/dangnguyenducanh/raft-kv/internal/raft"
)

// faults schedules the nemesis: from faultStart to faultEnd it fires a fault
// every 0.5-3 s, according to the profile; at faultEnd everything is healed.
type faults struct {
	s    *Sim
	rnd  *rand.Rand
	fig8 *fig8
	cu   *catchup
	dis  *disrupt
}

func (f *faults) leaderCommitted(n *node, idx uint64) {
	if f.fig8 != nil {
		f.fig8.leaderCommitted(n, idx)
	}
}

func (s *Sim) startFaults() {
	f := &faults{s: s, rnd: s.stream("faults")}
	s.flt = f
	cfg := s.prof.cfg()
	for _, n := range s.nodes {
		n.rate = s.pickRate()
	}
	if s.prof == Figure8 {
		f.fig8Start()
		return
	}
	if s.prof == Catchup {
		f.catchupStart()
		return
	}
	if s.prof == Disrupt {
		f.disruptStart()
		return
	}
	if cfg.lossy {
		s.net.drop = 0.03 + 0.17*f.rnd.Float64()
		s.net.dup = 0.10 * f.rnd.Float64()
		s.net.spikes = true
	}
	var kinds []func()
	if cfg.partitions {
		kinds = append(kinds, f.bipartition, f.isolateLeader, f.oneWay, f.isolateLeader)
	}
	if cfg.crashes {
		kinds = append(kinds, f.crashOne, f.crashLeader, f.crashOne, f.powerLoss)
	}
	if cfg.pauses {
		kinds = append(kinds, f.pause)
	}
	if len(kinds) == 0 {
		return
	}
	var tick func()
	tick = func() {
		if s.now >= s.faultEnd || s.stop {
			return
		}
		kinds[f.rnd.IntN(len(kinds))]()
		s.after(300*Millisecond+Time(f.rnd.Int64N(int64(1700*Millisecond))), tick)
	}
	s.at(s.faultStart, tick)
}

// heal ends every fault: the network becomes perfect, links are restored,
// every node is restarted and unpaused. (Clock skew stays: it is a property
// of the hardware, not a transient fault.)
func (s *Sim) heal() {
	s.healed = true
	s.mix("heal", 0, 0, 0)
	s.net.drop, s.net.dup, s.net.spikes = 0, 0, false
	for i := range s.net.blocked {
		for j := range s.net.blocked[i] {
			s.net.blocked[i][j] = 0
		}
	}
	for _, n := range s.nodes {
		n := n
		if !n.up {
			s.restartNode(n)
		}
		if n.paused {
			n.paused = false
			n.drain()
		}
	}
}

func (f *faults) healAfter(min, spread Time, undo func()) {
	f.s.after(min+Time(f.rnd.Int64N(int64(spread))), func() {
		if !f.s.healed {
			undo()
		}
	})
}

func (f *faults) bipartition() {
	s := f.s
	n := len(s.nodes)
	perm := f.rnd.Perm(n)
	k := 1 + f.rnd.IntN(n-1)
	side := make([]bool, n)
	for _, i := range perm[:k] {
		side[i] = true
	}
	s.stats.Partitions++
	s.mix("partition", uint64(k), 0, 0)
	f.cutSides(side, 1)
	f.healAfter(Second, 5*Second, func() { f.cutSides(side, -1) })
}

func (f *faults) cutSides(side []bool, delta int) {
	for i := range side {
		for j := range side {
			if side[i] != side[j] {
				f.s.net.cut(i, j, delta)
			}
		}
	}
}

func (f *faults) leader() *node {
	var best *node
	for _, n := range f.s.nodes {
		if n.up && n.r.Status().Role == raft.Leader {
			if best == nil || n.r.Status().Term > best.r.Status().Term {
				best = n
			}
		}
	}
	return best
}

func (f *faults) isolateLeader() {
	l := f.leader()
	if l == nil {
		return
	}
	s := f.s
	s.stats.Partitions++
	s.mix("isolate", l.id, 0, 0)
	i := int(l.id - 1)
	side := make([]bool, len(s.nodes))
	side[i] = true
	f.cutSides(side, 1)
	f.healAfter(Second, 4*Second, func() { f.cutSides(side, -1) })
}

func (f *faults) oneWay() {
	s := f.s
	n := len(s.nodes)
	a, b := f.rnd.IntN(n), f.rnd.IntN(n)
	if a == b {
		return
	}
	s.stats.Partitions++
	s.mix("oneway", uint64(a), uint64(b), 0)
	s.net.cut(a, b, 1)
	f.healAfter(Second, 4*Second, func() { s.net.cut(a, b, -1) })
}

func (f *faults) crash(n *node, power bool) {
	if f.s.healed {
		return // a delayed fault must not outlive the final heal
	}
	f.s.crashNode(n, power)
	d := 200*Millisecond + Time(f.rnd.Int64N(int64(4*Second)))
	f.s.after(d, func() {
		if !f.s.healed {
			f.s.restartNode(n)
		}
	})
}

func (f *faults) crashOne() {
	n := f.s.nodes[f.rnd.IntN(len(f.s.nodes))]
	if n.up {
		f.crash(n, false)
	}
}

// crashLeader kills the leader a few milliseconds after it started replicating,
// the interleaving that Figure 8 of the paper is about.
func (f *faults) crashLeader() {
	l := f.leader()
	if l == nil {
		return
	}
	delay := Time(f.rnd.Int64N(int64(30 * Millisecond)))
	f.s.after(delay, func() {
		if l.up {
			f.crash(l, false)
		}
	})
}

func (f *faults) powerLoss() {
	for _, n := range f.s.nodes {
		if n.up {
			f.crash(n, true)
		}
	}
}

func (f *faults) pause() {
	n := f.s.nodes[f.rnd.IntN(len(f.s.nodes))]
	if !n.up || n.paused {
		return
	}
	f.s.stats.Pauses++
	f.s.mix("pause", n.id, 0, 0)
	n.paused = true
	f.s.after(Time(f.rnd.Int64N(int64(Second))), func() {
		if n.up && n.paused {
			n.paused = false
			n.drain()
			n.s.chk.afterEvent(n)
		}
	})
}

// leaderElected is the "ghost leader" nemesis: with some probability the node
// that just won an election is killed a few milliseconds later, usually before
// its no-op entry reached anybody. Its log then holds an entry of a term that
// no other node has; this is the ingredient of Figure 8 of the paper.
func (f *faults) leaderElected(n *node) {
	if f.fig8 != nil {
		f.fig8.leaderElected(n)
		return
	}
	if f.s.healed || !f.s.prof.cfg().crashes || f.s.now < f.s.faultStart {
		return
	}
	if f.rnd.IntN(100) < 20 {
		delay := Time(f.rnd.Int64N(int64(8 * Millisecond)))
		epoch := n.epoch
		f.s.after(delay, func() {
			if n.up && n.epoch == epoch {
				f.crash(n, false)
			}
		})
	}
}
