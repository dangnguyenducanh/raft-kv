package storage

import (
	"fmt"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
)

// Model is the in-memory image of the persistent state. Both implementations
// (wal and simstore) apply the same operations to it, so the semantics of
// "truncate then append" and "snapshot with or without suffix" live in exactly
// one place.
type Model struct {
	Term     uint64
	Vote     uint64
	Snap     SnapMeta
	SnapData []byte
	Entries  []*pb.Entry // entries after Snap.Index
	bytes    int
}

func (m *Model) SetHardState(term, vote uint64) { m.Term, m.Vote = term, vote }

// LastIndex is the index of the last retained entry (or the snapshot index).
func (m *Model) LastIndex() uint64 { return m.Snap.Index + uint64(len(m.Entries)) }

// TermAt returns the term of the entry at index i; ok is false when i is not in
// the retained log (i == snapshot index is answered from the snapshot meta).
func (m *Model) TermAt(i uint64) (uint64, bool) {
	if i == m.Snap.Index {
		return m.Snap.Term, true
	}
	if i < m.Snap.Index || i > m.LastIndex() {
		return 0, false
	}
	return m.Entries[i-m.Snap.Index-1].Term, true
}

// Append truncates the log after prev and appends ents. It panics on a gap or
// on entries whose Index does not match their position: that is a bug in the
// caller (Raft), never a runtime condition.
func (m *Model) Append(prev uint64, ents []*pb.Entry) {
	if prev < m.Snap.Index || prev > m.LastIndex() {
		panic(fmt.Sprintf("storage: Append prev=%d outside [snap=%d, last=%d]", prev, m.Snap.Index, m.LastIndex()))
	}
	keep := int(prev - m.Snap.Index)
	for _, e := range m.Entries[keep:] {
		m.bytes -= EntrySize(e)
	}
	m.Entries = m.Entries[:keep]
	for i, e := range ents {
		if e.Index != prev+1+uint64(i) {
			panic(fmt.Sprintf("storage: entry %d has index %d, want %d", i, e.Index, prev+1+uint64(i)))
		}
		m.bytes += EntrySize(e)
	}
	m.Entries = append(m.Entries, ents...)
}

// SaveSnapshot installs a snapshot; see Storage.SaveSnapshot.
func (m *Model) SaveSnapshot(meta SnapMeta, data []byte, keepSuffix bool) {
	if keepSuffix && meta.Index >= m.Snap.Index && meta.Index <= m.LastIndex() {
		drop := int(meta.Index - m.Snap.Index)
		for _, e := range m.Entries[:drop] {
			m.bytes -= EntrySize(e)
		}
		// copy so the dropped prefix can be garbage collected
		m.Entries = append([]*pb.Entry(nil), m.Entries[drop:]...)
	} else {
		m.Entries = nil
		m.bytes = 0
	}
	m.Snap = meta
	m.SnapData = data
}

func (m *Model) LogBytes() int { return m.bytes }

// State returns a copy-safe view for Load. Entries are immutable once stored.
func (m *Model) State() State {
	return State{
		Term: m.Term, Vote: m.Vote, Snap: m.Snap, SnapData: m.SnapData,
		Entries: append([]*pb.Entry(nil), m.Entries...),
	}
}

// Clone makes an independent copy (entries themselves are shared; they are
// never mutated).
func (m *Model) Clone() *Model {
	c := *m
	c.Entries = append([]*pb.Entry(nil), m.Entries...)
	return &c
}
