// Package sim is the deterministic simulator: a virtual clock, a seeded random
// number generator, a simulated network and simulated disks, driving the very
// same internal/raft code that production uses. One seed determines the whole
// run (message delays and losses, partitions, crashes, torn writes, clock
// skew, client workload), so a failing seed replays bit for bit.
//
// Everything here runs on one goroutine. Nothing reads the wall clock and no
// map is iterated where the order could influence behaviour.
package sim

import (
	"container/heap"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"time"
)

// Time is virtual time in nanoseconds.
type Time = int64

const (
	Millisecond Time = 1_000_000
	Second      Time = 1000 * Millisecond
)

type event struct {
	at  Time
	seq uint64
	f   func()
}

type eventHeap []event

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	if h[i].at != h[j].at {
		return h[i].at < h[j].at
	}
	return h[i].seq < h[j].seq
}
func (h eventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(x any)   { *h = append(*h, x.(event)) }
func (h *eventHeap) Pop() any {
	old := *h
	n := len(old)
	e := old[n-1]
	*h = old[:n-1]
	return e
}

// traceRec is one entry of the ring buffer shown with a failure.
type traceRec struct {
	at   Time
	kind string
	node uint64
	a, b uint64
}

const traceRing = 256

// maxEvents bounds a run (a normal one needs ~60k): a livelock becomes a
// reported failure instead of a hung test.
const maxEvents = 1_000_000

type Sim struct {
	seed uint64
	now  Time
	seq  uint64
	q    eventHeap
	stop bool

	// trace hash over every event (determinism test) and the tail for failures
	hash  uint64
	ring  [traceRing]traceRec
	ringN int

	fail *Failure

	prof  Profile
	nodes []*node // index = id-1
	net   *net
	chk   *checker
	wl    *workload
	flt   *faults

	// run shape
	faultStart, faultEnd Time
	healed               bool

	stats Stats

	// KV mode
	kvMode      bool
	snapBytes   int
	kl          *kvLoad
	leaderTimes []Time // when each new leader was first seen
}

// stream derives an independent PRNG for a purpose, so adding a draw in one
// place never shifts the numbers another place sees.
func (s *Sim) stream(purpose string) *rand.Rand {
	h := fnv.New64a()
	h.Write([]byte(purpose))
	return rand.New(rand.NewPCG(s.seed, h.Sum64()))
}

func (s *Sim) at(t Time, f func()) {
	s.seq++
	heap.Push(&s.q, event{at: t, seq: s.seq, f: f})
}

func (s *Sim) after(d Time, f func()) { s.at(s.now+d, f) }

// mix folds one event into the trace hash and the ring buffer.
func (s *Sim) mix(kind string, node, a, b uint64) {
	const prime = 1099511628211
	h := s.hash
	for _, v := range [...]uint64{uint64(s.now), uint64(len(kind)), uint64(kind[0]), node, a, b} {
		h ^= v
		h *= prime
	}
	s.hash = h
	s.ring[s.ringN%traceRing] = traceRec{s.now, kind, node, a, b}
	s.ringN++
}

// Failure is the first violated property of a run.
type Failure struct {
	Class string // ElectionSafety, LogMatching, ...
	Msg   string
	At    Time
}

func (f *Failure) String() string {
	return fmt.Sprintf("%s at t=%s: %s", f.Class, time.Duration(f.At), f.Msg)
}

func (s *Sim) violate(class, format string, args ...any) {
	if s.fail == nil {
		s.fail = &Failure{Class: class, Msg: fmt.Sprintf(format, args...), At: s.now}
		s.stop = true
	}
}

// stateDump describes every node (role, term, commit, log terms) for a failure report.
func (s *Sim) stateDump() string {
	var out string
	for _, n := range s.nodes {
		if !n.up {
			out += fmt.Sprintf("n%d: DOWN, durable %+v\n", n.id, func() any { st, _ := n.store.Load(); return [3]uint64{st.Term, st.Snap.Index, uint64(len(st.Entries))} }())
			continue
		}
		st := n.r.Status()
		out += fmt.Sprintf("n%d: %s term=%d commit=%d applied=%d snap=%d last=%d log terms:", n.id, st.Role, st.Term, st.Commit, n.applied, st.SnapIndex, st.LastIndex)
		for _, e := range n.r.Log() {
			out += fmt.Sprintf(" %d:%d", e.Index, e.Term)
		}
		out += "\n"
	}
	return out
}

// TraceTail renders the last events before a failure.
func (s *Sim) TraceTail() string {
	var out string
	n := min(s.ringN, traceRing)
	for i := s.ringN - n; i < s.ringN; i++ {
		r := s.ring[i%traceRing]
		out += fmt.Sprintf("%12s %-10s n%d %d %d\n", time.Duration(r.at), r.kind, r.node, r.a, r.b)
	}
	return out
}

// run executes events until the queue is empty, a failure is found or the
// virtual deadline passes.
func (s *Sim) run(deadline Time) {
	for len(s.q) > 0 && !s.stop {
		e := heap.Pop(&s.q).(event)
		if e.at > deadline {
			s.now = deadline
			return
		}
		s.now = e.at
		s.stats.Events++
		e.f()
		if s.stats.Events > maxEvents {
			s.violate("Liveness", "event budget of %d exceeded: the run does not settle", maxEvents)
		}
	}
}
