// Package rsm hosts a replicated state machine on top of a Raft core: it
// remembers which client request waits for which log index, applies committed
// entries to the state machine, answers the waiting requests, and decides when
// to take a snapshot and let Raft compact its log (section 7 of the paper).
//
// Like the Raft core it is a plain state machine: no goroutines, no clock. The
// host (the simulator or the production runtime) calls it from the same loop
// that drives Raft, in this order for every Ready batch:
//
//	Restore (if rd.Snapshot != nil), ApplyEntry for each committed entry,
//	raft.Advance(rd), MaybeCompact
//
// and calls Check after every event so that requests of a deposed leader are
// answered with ErrNotLeader.
package rsm

import (
	"slices"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/raft"
)

// StateMachine is what a service implements. Apply must be deterministic.
type StateMachine interface {
	Apply(cmd []byte) []byte
	// Snapshot encodes the state after the last Apply, deterministically.
	Snapshot() []byte
	Restore(snapshot []byte) error
}

// Err is the outcome of a submitted command as far as consensus goes.
type Err uint8

const (
	OK Err = iota
	// ErrNotLeader: this replica is not (or no longer) the leader, or the entry
	// at the index the request was proposed at is not the request's entry. The
	// command may or may not have been (or later be) executed; the client
	// retries with the same (client_id, seq) and the state machine dedups.
	ErrNotLeader
)

type pending struct {
	term  uint64
	reply func(result []byte, err Err)
}

type Server struct {
	r         *raft.Raft
	sm        StateMachine
	threshold int // snapshot when the retained log exceeds this many bytes (0 = never)
	waiting   map[uint64]pending
}

func New(r *raft.Raft, sm StateMachine, snapshotThresholdBytes int) *Server {
	return &Server{r: r, sm: sm, threshold: snapshotThresholdBytes, waiting: map[uint64]pending{}}
}

// Submit proposes cmd. reply is called exactly once unless this replica
// crashes first: with the state machine's result after the command was
// applied, or with ErrNotLeader.
func (s *Server) Submit(cmd []byte, reply func(result []byte, err Err)) {
	idx, term, ok := s.r.Propose(cmd)
	if !ok {
		reply(nil, ErrNotLeader)
		return
	}
	if old, dup := s.waiting[idx]; dup {
		// The index was proposed in an earlier term and the entry was
		// overwritten by the truncation that made room for this one.
		delete(s.waiting, idx)
		old.reply(nil, ErrNotLeader)
	}
	s.waiting[idx] = pending{term: term, reply: reply}
}

// ApplyEntry applies one committed entry and answers the request waiting for
// its index. It returns the state machine's result (nil for a no-op entry).
//
// A request is answered with a result only if the entry that committed at its
// index is the one it proposed, which is the case iff the terms agree (a log
// has at most one entry per index and term, section 5.3).
func (s *Server) ApplyEntry(e *pb.Entry) []byte {
	var res []byte
	if e.Type == pb.EntryType_ENTRY_COMMAND {
		res = s.sm.Apply(e.Data)
	}
	if p, ok := s.waiting[e.Index]; ok {
		delete(s.waiting, e.Index)
		if p.term == e.Term {
			p.reply(res, OK)
		} else {
			p.reply(nil, ErrNotLeader)
		}
	}
	return res
}

// Restore replaces the state machine's state by a snapshot received from the
// leader (or recovered from disk at startup).
func (s *Server) Restore(snapshot []byte) error {
	s.failAll()
	return s.sm.Restore(snapshot)
}

// MaybeCompact takes a snapshot of everything applied so far and lets Raft
// drop the log through that index, once the retained log exceeds the
// threshold. Call it after raft.Advance.
func (s *Server) MaybeCompact() error {
	if s.threshold <= 0 || s.r.LogBytes() <= s.threshold {
		return nil
	}
	st := s.r.Status()
	if st.Applied <= st.SnapIndex {
		return nil
	}
	return s.r.Compact(st.Applied, s.sm.Snapshot())
}

// Check answers the requests that can no longer be served: after this
// replica stopped being leader, or when the term moved on (the entry of a
// request proposed in an older term may still commit through the new leader,
// but this replica no longer promises the client anything).
func (s *Server) Check() {
	if len(s.waiting) == 0 {
		return
	}
	st := s.r.Status()
	if st.Role == raft.Leader {
		for _, idx := range s.indexes() {
			if p := s.waiting[idx]; p.term != st.Term {
				delete(s.waiting, idx)
				p.reply(nil, ErrNotLeader)
			}
		}
		return
	}
	s.failAll()
}

// Waiting is the number of requests waiting for a commit (tests, status).
func (s *Server) Waiting() int { return len(s.waiting) }

func (s *Server) failAll() {
	for _, idx := range s.indexes() {
		p := s.waiting[idx]
		delete(s.waiting, idx)
		p.reply(nil, ErrNotLeader)
	}
}

// indexes lists the waiting indexes in increasing order: replies must go out
// in a fixed order so that one seed replays the same way.
func (s *Server) indexes() []uint64 {
	idx := make([]uint64, 0, len(s.waiting))
	for i := range s.waiting {
		idx = append(idx, i)
	}
	slices.Sort(idx)
	return idx
}
