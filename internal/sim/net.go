package sim

import (
	"math/rand/v2"

	"google.golang.org/protobuf/proto"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
)

// net is the simulated network: every message is marshalled, may be dropped,
// duplicated, delayed (independent delays make messages reorder) and is cut by
// partitions at send time and again at delivery time.
type net struct {
	s   *Sim
	rnd *rand.Rand

	blocked [][]int // refcount of partitions cutting from -> to (index id-1)

	drop, dup float64
	spikes    bool
	lo, hi    Time
}

func newNet(s *Sim, n int) *net {
	nt := &net{s: s, rnd: s.stream("net"), lo: 500_000, hi: 5 * Millisecond}
	nt.blocked = make([][]int, n)
	for i := range nt.blocked {
		nt.blocked[i] = make([]int, n)
	}
	return nt
}

func (nt *net) latency() Time {
	d := nt.lo + Time(nt.rnd.Int64N(int64(nt.hi-nt.lo)))
	if nt.spikes && nt.rnd.IntN(200) == 0 {
		d += 100*Millisecond + Time(nt.rnd.Int64N(int64(1900*Millisecond)))
	}
	return d
}

func (nt *net) cut(from, to int, delta int) { nt.blocked[from][to] += delta }

func (nt *net) send(from, to uint64, m *pb.Message) {
	s := nt.s
	s.stats.Messages++
	env := &pb.Envelope{Group: 0, From: from, To: to, Body: &pb.Envelope_Raft{Raft: m}}
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(env)
	if err != nil {
		panic(err)
	}
	if nt.blocked[from-1][to-1] > 0 || (nt.drop > 0 && nt.rnd.Float64() < nt.drop) {
		s.stats.Drops++
		return
	}
	nt.schedule(from, to, b)
	if nt.dup > 0 && nt.rnd.Float64() < nt.dup {
		s.stats.Dups++
		nt.schedule(from, to, b)
	}
}

func (nt *net) schedule(from, to uint64, b []byte) {
	s := nt.s
	s.after(nt.latency(), func() {
		dst := s.nodes[to-1]
		if !dst.up || nt.blocked[from-1][to-1] > 0 {
			s.stats.Drops++
			return
		}
		env := &pb.Envelope{}
		if err := proto.Unmarshal(b, env); err != nil {
			panic(err)
		}
		m := env.GetRaft()
		s.mix("deliver", to, from, uint64(m.Type)<<56^m.Term<<24^m.MatchIndex^uint64(len(m.Entries)))
		dst.event(func() { dst.r.Step(m) })
	})
}
