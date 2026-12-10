// Package simstore is the in-memory Storage used by the simulator. It keeps a
// durable image plus the operations that are not yet safely on disk, so a
// simulated crash can lose exactly what a real crash could lose.
//
// Life of an operation:
//
//	buffered (pending)  --Sync()-->  in flight  --Settle()-->  durable
//
// Sync() is the call Raft makes; in the simulator an fsync takes virtual time,
// so the node calls Settle() when the fsync "completes". A crash in between
// keeps a random prefix of the in-flight and pending operations (operations
// are atomic records, like WAL records protected by a CRC, so a torn write
// shows up as a shorter prefix).
package simstore

import (
	"math/rand/v2"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/storage"
)

type opKind uint8

const (
	opHard opKind = iota
	opAppend
	opSnap
)

type op struct {
	kind       opKind
	term, vote uint64
	prev       uint64
	ents       []*pb.Entry
	meta       storage.SnapMeta
	data       []byte
	keep       bool
}

type Store struct {
	durable  *storage.Model // everything that survives any crash
	view     *storage.Model // durable + inflight + pending: what Raft sees while running
	inflight []op
	pending  []op

	// PreserveOnCrash makes the next Crash keep every in-flight operation (the
	// fsync finished a moment before the power went). Scripted scenarios use it
	// to make a particular write survive.
	PreserveOnCrash bool

	// Syncs counts Sync calls that had work to do (used by tests and stats).
	Syncs int
}

func New() *Store {
	return &Store{durable: &storage.Model{}, view: &storage.Model{}}
}

func apply(m *storage.Model, o op) {
	switch o.kind {
	case opHard:
		m.SetHardState(o.term, o.vote)
	case opAppend:
		m.Append(o.prev, o.ents)
	case opSnap:
		m.SaveSnapshot(o.meta, o.data, o.keep)
	}
}

func (s *Store) Load() (storage.State, error) { return s.view.State(), nil }

func (s *Store) SetHardState(term, vote uint64) {
	o := op{kind: opHard, term: term, vote: vote}
	s.pending = append(s.pending, o)
	apply(s.view, o)
}

func (s *Store) Append(prev uint64, ents []*pb.Entry) {
	o := op{kind: opAppend, prev: prev, ents: append([]*pb.Entry(nil), ents...)}
	s.pending = append(s.pending, o)
	apply(s.view, o)
}

func (s *Store) SaveSnapshot(meta storage.SnapMeta, data []byte, keepSuffix bool) {
	o := op{kind: opSnap, meta: meta, data: data, keep: keepSuffix}
	s.pending = append(s.pending, o)
	apply(s.view, o)
}

// Sync starts the "fsync": pending operations become in flight. They are not
// crash-proof until Settle.
func (s *Store) Sync() error {
	if len(s.pending) > 0 {
		s.Syncs++
		s.inflight = append(s.inflight, s.pending...)
		s.pending = nil
	}
	return nil
}

// Settle completes the fsync: everything in flight is now durable.
func (s *Store) Settle() {
	for _, o := range s.inflight {
		apply(s.durable, o)
	}
	s.inflight = nil
}

func (s *Store) LogBytes() int { return s.view.LogBytes() }

// Crash simulates a power loss or kill: it keeps the durable image plus a
// random-length prefix of the in-flight and pending operations, drops the
// rest, and returns the recovered store (the receiver must not be used
// again). With probability 1/2 nothing beyond the durable image survives.
func (s *Store) Crash(rng *rand.Rand) *Store {
	rest := append(append([]op(nil), s.inflight...), s.pending...)
	keep := 0
	if s.PreserveOnCrash {
		keep = len(rest)
	} else if len(rest) > 0 && rng.IntN(2) == 0 {
		keep = rng.IntN(len(rest) + 1)
	}
	for _, o := range rest[:keep] {
		apply(s.durable, o)
	}
	return &Store{durable: s.durable, view: s.durable.Clone()}
}
