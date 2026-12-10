// Package kv is the replicated key-value state machine of one Raft group
// (SPEC 5.7): Get, Put, Append and CAS on string keys, with exactly-once
// execution per client.
//
// The package has no goroutines, no clock and no randomness: Apply is a pure
// function of the state and the command, so every replica that applies the
// same log reaches the same state and gives the same replies.
package kv

import (
	"encoding/binary"
	"errors"
	"hash/fnv"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/raft"
)

// session is what the state machine remembers about one client: the last
// request it executed and the reply. Section 8 of the Raft paper: "each client
// is assigned a unique identifier and assigns unique serial numbers to every
// command; the state machine tracks the latest serial number processed for
// each client, along with the associated response. If it receives a command
// whose serial number has already been executed, it responds immediately
// without re-executing the request."
type session struct {
	seq   uint64
	reply []byte // marshalled pb.Response of request seq
}

// Store is the state machine. A key that exists maps to its value (possibly the
// empty string); a missing key is absent from the map, so "exists" needs no
// separate flag.
type Store struct {
	m        map[string]string
	sessions map[uint64]*session
}

func New() *Store {
	return &Store{m: map[string]string{}, sessions: map[uint64]*session{}}
}

func marshal(r *pb.Response) []byte {
	// Deterministic: the bytes are compared byte for byte across replicas.
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(r)
	if err != nil {
		panic(err)
	}
	return b
}

// Apply executes one committed command (a marshalled pb.Request) and returns
// the marshalled pb.Response.
//
// Exactly-once (SPEC 5.7): seq < lastSeq is a stale retransmission of a request
// the client has already moved past (reply STALE, nobody is waiting);
// seq == lastSeq returns the cached reply without executing again;
// seq > lastSeq executes and caches the reply.
func (s *Store) Apply(cmd []byte) []byte {
	var req pb.Request
	if err := proto.Unmarshal(cmd, &req); err != nil {
		// Not a request (the simulator's Figure 8 script proposes raw bytes).
		// Every replica ignores it the same way.
		return nil
	}
	if raft.Mutant != "M7" { // mutant M7: no deduplication, a retried Append runs twice
		if ss, ok := s.sessions[req.ClientId]; ok {
			if req.Seq < ss.seq {
				return marshal(&pb.Response{Err: pb.Err_STALE})
			}
			if req.Seq == ss.seq {
				return ss.reply
			}
		}
	}
	reply := marshal(s.exec(&req))
	s.sessions[req.ClientId] = &session{seq: req.Seq, reply: reply}
	return reply
}

// exec runs the operation itself (no session logic).
func (s *Store) exec(req *pb.Request) *pb.Response {
	switch req.Op {
	case pb.OpType_OP_GET:
		v, ok := s.m[req.Key]
		return &pb.Response{Value: v, Found: ok}
	case pb.OpType_OP_PUT:
		s.m[req.Key] = req.Value
		return &pb.Response{}
	case pb.OpType_OP_APPEND:
		s.m[req.Key] += req.Value // creates the key if it is missing
		return &pb.Response{}
	case pb.OpType_OP_CAS:
		v, ok := s.m[req.Key]
		switch {
		case !ok && !req.Create:
			return &pb.Response{Err: pb.Err_NO_KEY}
		case ok && v != req.Expect:
			return &pb.Response{Err: pb.Err_CAS_FAILED}
		}
		s.m[req.Key] = req.Value
		return &pb.Response{}
	}
	return &pb.Response{}
}

// Get reads the local state without going through the log. Only mutant M9
// uses it; the real read path is a log entry.
func (s *Store) Get(key string) *pb.Response {
	v, ok := s.m[key]
	return &pb.Response{Value: v, Found: ok}
}

// Digest is a hash of the whole state (map and sessions), for the simulator's
// "all replicas converged" check.
func (s *Store) Digest() uint64 {
	h := fnv.New64a()
	h.Write(s.Snapshot())
	return h.Sum64()
}

// Snapshot encodes the state deterministically: keys and client ids sorted.
//
//	uvarint #keys, then per key: string key, string value
//	uvarint #sessions, then per session: uvarint client, uvarint seq, bytes reply
//
// where string/bytes is a uvarint length followed by the bytes.
func (s *Store) Snapshot() []byte {
	d, ss := s.Parts()
	return append(d, ss...)
}

// Parts returns the two halves of the snapshot separately: the data section
// and the session section. A migrating shard ships both (SPEC 5.10): the data
// so the new owner serves the same values, the sessions so it also remembers
// which requests it already executed.
func (s *Store) Parts() (data, sessions []byte) {
	keys := make([]string, 0, len(s.m))
	for k := range s.m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	data = binary.AppendUvarint(data, uint64(len(keys)))
	for _, k := range keys {
		data = appendStr(data, k)
		data = appendStr(data, s.m[k])
	}
	ids := make([]uint64, 0, len(s.sessions))
	for id := range s.sessions {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	sessions = binary.AppendUvarint(sessions, uint64(len(ids)))
	for _, id := range ids {
		ss := s.sessions[id]
		sessions = binary.AppendUvarint(sessions, id)
		sessions = binary.AppendUvarint(sessions, ss.seq)
		sessions = appendStr(sessions, string(ss.reply))
	}
	return data, sessions
}

func appendStr(b []byte, s string) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

var errCorrupt = errors.New("kv: corrupt snapshot")

type reader struct {
	b   []byte
	err error
}

func (r *reader) uvarint() uint64 {
	v, n := binary.Uvarint(r.b)
	if n <= 0 {
		r.err = errCorrupt
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *reader) str() string {
	n := r.uvarint()
	if r.err != nil || n > uint64(len(r.b)) {
		r.err = errCorrupt
		return ""
	}
	s := string(r.b[:n])
	r.b = r.b[n:]
	return s
}

func readData(r *reader) map[string]string {
	m := map[string]string{}
	for n := r.uvarint(); n > 0 && r.err == nil; n-- {
		k := r.str()
		m[k] = r.str()
	}
	return m
}

func readSessions(r *reader) map[uint64]*session {
	sessions := map[uint64]*session{}
	for n := r.uvarint(); n > 0 && r.err == nil; n-- {
		id, seq := r.uvarint(), r.uvarint()
		sessions[id] = &session{seq: seq, reply: []byte(r.str())}
	}
	return sessions
}

// Restore replaces the state by a snapshot made by Snapshot.
func (s *Store) Restore(data []byte) error {
	r := &reader{b: data}
	m := readData(r)
	sessions := readSessions(r)
	if r.err != nil || len(r.b) != 0 {
		return errCorrupt
	}
	s.m, s.sessions = m, sessions
	return nil
}

// FromParts builds a store from the two halves made by Parts. An empty
// sessions slice means "no sessions" (used by mutant M10 and by new shards).
func FromParts(data, sessions []byte) (*Store, error) {
	s := New()
	if len(data) > 0 {
		r := &reader{b: data}
		s.m = readData(r)
		if r.err != nil || len(r.b) != 0 {
			return nil, errCorrupt
		}
	}
	if len(sessions) > 0 {
		r := &reader{b: sessions}
		s.sessions = readSessions(r)
		if r.err != nil || len(r.b) != 0 {
			return nil, errCorrupt
		}
	}
	return s, nil
}
