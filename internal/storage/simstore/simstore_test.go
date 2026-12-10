package simstore

import (
	"math/rand/v2"
	"testing"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/storage"
)

func ents(from, to uint64) []*pb.Entry {
	var out []*pb.Entry
	for i := from; i <= to; i++ {
		out = append(out, &pb.Entry{Index: i, Term: 1})
	}
	return out
}

// Settled data always survives a crash, whatever the random choice.
func TestSettledSurvivesCrash(t *testing.T) {
	for seed := uint64(0); seed < 50; seed++ {
		s := New()
		s.SetHardState(3, 2)
		s.Append(0, ents(1, 4))
		s.Sync()
		s.Settle()
		r := s.Crash(rand.New(rand.NewPCG(seed, 1)))
		st, _ := r.Load()
		if st.Term != 3 || st.Vote != 2 || len(st.Entries) != 4 {
			t.Fatalf("seed %d: settled state lost: %+v", seed, st)
		}
	}
}

// Unsynced and in-flight operations can be lost, but never reordered or torn
// inside one operation: the recovered log is always a prefix of the operations.
func TestUnsyncedLossIsAPrefix(t *testing.T) {
	sawLoss, sawKeep := false, false
	for seed := uint64(0); seed < 200; seed++ {
		s := New()
		s.Append(0, ents(1, 2))
		s.Sync() // in flight, not settled
		s.Append(2, ents(3, 4))
		s.SetHardState(9, 0) // pending
		r := s.Crash(rand.New(rand.NewPCG(seed, 2)))
		st, _ := r.Load()
		n := uint64(len(st.Entries))
		if n != 0 && n != 2 && n != 4 {
			t.Fatalf("seed %d: torn operation, %d entries", seed, n)
		}
		if st.Term == 9 && n != 4 {
			t.Fatalf("seed %d: later operation survived without the earlier one", seed)
		}
		sawLoss = sawLoss || n < 4
		sawKeep = sawKeep || n == 4
	}
	if !sawLoss || !sawKeep {
		t.Fatal("crash never lost data or never kept it: the fault model is degenerate")
	}
}

func TestSnapshotSemantics(t *testing.T) {
	s := New()
	s.Append(0, ents(1, 6))
	s.SaveSnapshot(storage.SnapMeta{Index: 4, Term: 1}, []byte("S"), true)
	st, _ := s.Load()
	if st.Snap.Index != 4 || len(st.Entries) != 2 || st.Entries[0].Index != 5 {
		t.Fatalf("keepSuffix: %+v", st)
	}
	s.SaveSnapshot(storage.SnapMeta{Index: 10, Term: 2}, []byte("T"), false)
	st, _ = s.Load()
	if st.Snap.Index != 10 || len(st.Entries) != 0 || string(st.SnapData) != "T" {
		t.Fatalf("discard: %+v", st)
	}
}

// Crash during compaction (SPEC M4 c): a snapshot is one atomic operation, so
// a crash before it settles leaves the old state (full log, no snapshot) and a
// crash after it leaves the new one (snapshot plus the suffix). Nothing in
// between: never a snapshot with the dropped prefix still missing from the log,
// never a log that lost its prefix without the snapshot that replaces it.
func TestCrashDuringCompaction(t *testing.T) {
	sawOld, sawNew := false, false
	for seed := uint64(0); seed < 200; seed++ {
		s := New()
		s.Append(0, ents(1, 10))
		s.Sync()
		s.Settle()
		s.SaveSnapshot(storage.SnapMeta{Index: 6, Term: 1}, []byte("S6"), true) // compaction in progress
		if seed%2 == 0 {
			s.Sync() // in flight: not durable yet
		}
		st, _ := s.Crash(rand.New(rand.NewPCG(seed, 3))).Load()
		switch {
		case st.Snap.Index == 0 && len(st.Entries) == 10 && st.SnapData == nil:
			sawOld = true
		case st.Snap.Index == 6 && string(st.SnapData) == "S6" && len(st.Entries) == 4 && st.Entries[0].Index == 7:
			sawNew = true
		default:
			t.Fatalf("seed %d: recovered a state that is neither before nor after the compaction: snap=%d entries=%d", seed, st.Snap.Index, len(st.Entries))
		}
	}
	if !sawOld || !sawNew {
		t.Fatalf("both outcomes must occur (old %v, new %v)", sawOld, sawNew)
	}
}
