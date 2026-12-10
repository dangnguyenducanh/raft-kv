// Package storage defines what Raft needs from stable storage.
//
// Raft only ever calls the mutating methods (SetHardState, Append,
// SaveSnapshot) to *buffer* a change; nothing is guaranteed to survive a crash
// until Sync returns. Raft calls Sync before it releases any message or
// committed entry that depends on the buffered data (Figure 2: "updated on
// stable storage before responding to RPCs"), and one Sync covers the whole
// batch (group commit).
package storage

import "github.com/dangnguyenducanh/raft-kv/internal/pb"

// SnapMeta identifies the last log entry a snapshot covers.
type SnapMeta struct {
	Index uint64
	Term  uint64
}

// State is what Load returns after a restart.
type State struct {
	Term     uint64
	Vote     uint64 // 0 = voted for nobody
	Snap     SnapMeta
	SnapData []byte
	// Entries are the log entries after Snap.Index, contiguous, starting at
	// Snap.Index+1.
	Entries []*pb.Entry
}

type Storage interface {
	Load() (State, error)
	// SetHardState buffers a new currentTerm/votedFor pair.
	SetHardState(term, votedFor uint64)
	// Append buffers "truncate the log after prevIndex, then append ents".
	// prevIndex must be >= the snapshot index.
	Append(prevIndex uint64, ents []*pb.Entry)
	// SaveSnapshot buffers a new snapshot. With keepSuffix the log entries
	// after meta.Index are kept (normal compaction, or InstallSnapshot when the
	// log has a matching entry at meta.Index); without it the whole log is
	// dropped (Figure 13 rule 7).
	SaveSnapshot(meta SnapMeta, data []byte, keepSuffix bool)
	// Sync makes everything buffered so far durable.
	Sync() error
	// LogBytes is the approximate size of the retained log entries; the state
	// machine host uses it to decide when to snapshot.
	LogBytes() int
}

// EntrySize is the in-storage cost of one entry, used for LogBytes.
func EntrySize(e *pb.Entry) int { return 24 + len(e.Data) }
