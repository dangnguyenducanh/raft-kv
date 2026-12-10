package wal

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/storage"
)

func e(index, term uint64) *pb.Entry {
	return &pb.Entry{Index: index, Term: term, Type: pb.EntryType_ENTRY_COMMAND, Data: []byte(fmt.Sprintf("v%d", index))}
}

// key renders a state so two states can be compared.
func key(s storage.State) string {
	k := fmt.Sprintf("t%d v%d snap(%d,%d,%q)", s.Term, s.Vote, s.Snap.Index, s.Snap.Term, s.SnapData)
	for _, en := range s.Entries {
		k += fmt.Sprintf(" [%d:%d:%s]", en.Index, en.Term, en.Data)
	}
	return k
}

func checkInvariants(t *testing.T, s storage.State) {
	t.Helper()
	for i, en := range s.Entries {
		if en.Index != s.Snap.Index+1+uint64(i) {
			t.Fatalf("entry %d has index %d, snapshot index %d", i, en.Index, s.Snap.Index)
		}
	}
}

func mustOpen(t *testing.T, dir string, o Options) *WAL {
	t.Helper()
	w, err := Open(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func state(t *testing.T, w *WAL) storage.State {
	t.Helper()
	s, err := w.Load()
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestRoundTripAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	w := mustOpen(t, dir, Options{})
	w.SetHardState(3, 2)
	w.Append(0, []*pb.Entry{e(1, 1), e(2, 1), e(3, 2)})
	w.Append(2, []*pb.Entry{e(3, 3)}) // overwrite index 3
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	want := key(state(t, w))
	w.Close()
	w2 := mustOpen(t, dir, Options{})
	if got := key(state(t, w2)); got != want {
		t.Fatalf("after restart:\n got %s\nwant %s", got, want)
	}
	if w2.LogBytes() != w.LogBytes() {
		t.Fatalf("LogBytes %d vs %d", w2.LogBytes(), w.LogBytes())
	}
}

// buildHistory writes a series of synced operations and returns the state
// after each prefix of operations (index 0 = empty).
func buildHistory(t *testing.T, dir string, n int, rng *rand.Rand) []string {
	t.Helper()
	w := mustOpen(t, dir, Options{NoFsync: true})
	states := []string{key(state(t, w))}
	last := uint64(0)
	for i := 0; i < n; i++ {
		switch rng.IntN(3) {
		case 0:
			w.SetHardState(uint64(i), uint64(rng.IntN(4)))
		default:
			prev := last
			if last > 0 && rng.IntN(3) == 0 {
				prev = last - uint64(rng.IntN(int(last)))
			}
			var ents []*pb.Entry
			for k := 0; k < 1+rng.IntN(3); k++ {
				ents = append(ents, e(prev+1+uint64(k), uint64(i)))
			}
			w.Append(prev, ents)
			last = ents[len(ents)-1].Index
		}
		if err := w.Sync(); err != nil {
			t.Fatal(err)
		}
		states = append(states, key(state(t, w)))
	}
	w.Close()
	return states
}

func inSet(set []string, k string) bool {
	for _, s := range set {
		if s == k {
			return true
		}
	}
	return false
}

// A crash can cut the file anywhere: the recovered state must always be the
// state after some prefix of the operations, and the log must stay writable.
func TestTornTailAtEveryOffset(t *testing.T) {
	dir := t.TempDir()
	states := buildHistory(t, dir, 25, rand.New(rand.NewPCG(1, 1)))
	orig, err := os.ReadFile(filepath.Join(dir, "wal"))
	if err != nil {
		t.Fatal(err)
	}
	for cut := 0; cut <= len(orig); cut++ {
		d := t.TempDir()
		if err := os.WriteFile(filepath.Join(d, "wal"), orig[:cut], 0o644); err != nil {
			t.Fatal(err)
		}
		w := mustOpen(t, d, Options{NoFsync: true})
		s := state(t, w)
		checkInvariants(t, s)
		if !inSet(states, key(s)) {
			t.Fatalf("cut at %d/%d recovered a state that is no prefix of the history: %s", cut, len(orig), key(s))
		}
		// the torn tail must be gone: appending and reopening keeps everything
		w.SetHardState(99, 1)
		if err := w.Sync(); err != nil {
			t.Fatal(err)
		}
		w.Close()
		w2 := mustOpen(t, d, Options{NoFsync: true})
		if s2 := state(t, w2); s2.Term != 99 || s2.Vote != 1 {
			t.Fatalf("cut at %d: record appended after recovery was lost (term %d)", cut, s2.Term)
		}
		w2.Close()
	}
}

func TestBitFlipRecoversPrefix(t *testing.T) {
	dir := t.TempDir()
	states := buildHistory(t, dir, 25, rand.New(rand.NewPCG(2, 2)))
	orig, _ := os.ReadFile(filepath.Join(dir, "wal"))
	for pos := 0; pos < len(orig); pos++ {
		b := append([]byte(nil), orig...)
		b[pos] ^= 1 << (pos % 8)
		d := t.TempDir()
		os.WriteFile(filepath.Join(d, "wal"), b, 0o644)
		w := mustOpen(t, d, Options{NoFsync: true})
		s := state(t, w)
		checkInvariants(t, s)
		if !inSet(states, key(s)) {
			t.Fatalf("flip at byte %d recovered a non-prefix state %s", pos, key(s))
		}
		w.Close()
	}
}

// FuzzOpen: arbitrary bytes in place of the WAL never panic recovery and always
// yield a well-formed log. Run for 60 s with: go test -fuzz FuzzOpen -fuzztime 60s ./internal/storage/wal
func FuzzOpen(f *testing.F) {
	seedDir := f.TempDir()
	w, _ := Open(seedDir, Options{NoFsync: true})
	w.SetHardState(2, 1)
	w.Append(0, []*pb.Entry{e(1, 1), e(2, 2)})
	w.Sync()
	w.Close()
	good, _ := os.ReadFile(filepath.Join(seedDir, "wal"))
	f.Add(good)
	f.Add(good[:len(good)/2])
	f.Add([]byte{})
	f.Add([]byte("garbage garbage garbage"))
	f.Fuzz(func(t *testing.T, data []byte) {
		d := t.TempDir()
		if err := os.WriteFile(filepath.Join(d, "wal"), data, 0o644); err != nil {
			t.Skip()
		}
		w, err := Open(d, Options{NoFsync: true})
		if err != nil {
			t.Fatalf("recovery must tolerate any WAL bytes: %v", err)
		}
		checkInvariants(t, state(t, w))
		w.Append(w.m.LastIndex(), []*pb.Entry{e(w.m.LastIndex()+1, 1)})
		if err := w.Sync(); err != nil {
			t.Fatal(err)
		}
		w.Close()
	})
}

func TestSnapshotRewritesWALAndSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	w := mustOpen(t, dir, Options{})
	w.SetHardState(2, 1)
	var ents []*pb.Entry
	for i := uint64(1); i <= 10; i++ {
		ents = append(ents, e(i, 1))
	}
	w.Append(0, ents)
	w.Sync()
	w.SaveSnapshot(storage.SnapMeta{Index: 6, Term: 1}, []byte("state@6"), true)
	w.Append(10, []*pb.Entry{e(11, 2)}) // buffered in the same batch as the snapshot
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	w.Close()
	s := state(t, mustOpen(t, dir, Options{}))
	if s.Snap.Index != 6 || string(s.SnapData) != "state@6" || len(s.Entries) != 5 || s.Entries[0].Index != 7 || s.Entries[4].Term != 2 {
		t.Fatalf("recovered %s", key(s))
	}
}

// Every intermediate directory state of a snapshot write must recover to a
// consistent state: either the old one or the new snapshot with a log suffix
// that is consistent with it.
func TestCrashAtEveryStepOfSnapshotWrite(t *testing.T) {
	for _, keep := range []bool{true, false} {
		for _, step := range []string{"snapshot-written", "snapshot-renamed", "wal-new-written", "wal-renamed", ""} {
			t.Run(fmt.Sprintf("keep=%v/after=%q", keep, step), func(t *testing.T) {
				dir := t.TempDir()
				stop := false
				w := mustOpen(t, dir, Options{Hooks: Hooks{AfterStep: func(s string) error {
					if stop && s == step {
						return fmt.Errorf("simulated crash after %s", s)
					}
					return nil
				}}})
				w.SetHardState(4, 2)
				var ents []*pb.Entry
				for i := uint64(1); i <= 8; i++ {
					ents = append(ents, e(i, 3))
				}
				w.Append(0, ents)
				if err := w.Sync(); err != nil {
					t.Fatal(err)
				}
				before := key(state(t, w))
				// snapshot at 5 (term 3). keep=false models InstallSnapshot of a
				// snapshot from a different history: entry 5 has another term.
				meta := storage.SnapMeta{Index: 5, Term: 3}
				if !keep {
					meta = storage.SnapMeta{Index: 12, Term: 4}
				}
				w.SaveSnapshot(meta, []byte("S"), keep)
				stop = true
				err := w.Sync()
				if step != "" && err == nil {
					t.Fatal("hook did not fire")
				}
				// crash: abandon w without Close, recover from whatever is on disk
				r := mustOpen(t, dir, Options{})
				s := state(t, r)
				checkInvariants(t, s)
				if s.Term != 4 || s.Vote != 2 {
					t.Fatalf("hard state lost: %s", key(s))
				}
				switch {
				case key(s) == before: // crashed before the snapshot became visible
				case s.Snap.Index == meta.Index && string(s.SnapData) == "S":
					if keep {
						if len(s.Entries) != 3 || s.Entries[0].Index != 6 { // 6,7,8 survive
							t.Fatalf("suffix lost: %s", key(s))
						}
					} else if len(s.Entries) != 0 {
						t.Fatalf("log of a different history survived next to the snapshot: %s", key(s))
					}
				default:
					t.Fatalf("recovered neither the old nor the new state: %s", key(s))
				}
			})
		}
	}
}

func TestCorruptSnapshotRefusesToStart(t *testing.T) {
	dir := t.TempDir()
	w := mustOpen(t, dir, Options{})
	w.Append(0, []*pb.Entry{e(1, 1), e(2, 1)})
	w.SaveSnapshot(storage.SnapMeta{Index: 1, Term: 1}, []byte("S"), true)
	w.Sync()
	w.Close()
	p := filepath.Join(dir, "snapshot")
	b, _ := os.ReadFile(p)
	b[len(b)-1] ^= 0xff
	os.WriteFile(p, b, 0o644)
	if _, err := Open(dir, Options{}); err == nil {
		t.Fatal("a corrupt snapshot must not be silently ignored")
	}
}

// The log must not grow without bound when the application snapshots whenever
// LogBytes passes a threshold (checked here with 100k operations).
func TestLogSizeStaysBelowThresholdPlusBatch(t *testing.T) {
	const threshold, batch = 64 << 10, 16
	dir := t.TempDir()
	w := mustOpen(t, dir, Options{NoFsync: true})
	var last uint64
	maxBytes := 0
	for op := 0; op < 100000; op += batch {
		var ents []*pb.Entry
		for k := 0; k < batch; k++ {
			ents = append(ents, &pb.Entry{Index: last + 1 + uint64(k), Term: 1, Data: make([]byte, 100)})
		}
		w.Append(last, ents)
		last += batch
		if err := w.Sync(); err != nil {
			t.Fatal(err)
		}
		maxBytes = max(maxBytes, w.LogBytes())
		if w.LogBytes() > threshold {
			w.SaveSnapshot(storage.SnapMeta{Index: last, Term: 1}, []byte("state"), true)
			if err := w.Sync(); err != nil {
				t.Fatal(err)
			}
		}
	}
	if limit := threshold + batch*(100+24); maxBytes > limit {
		t.Fatalf("log reached %d bytes, limit %d", maxBytes, limit)
	}
	fi, _ := os.Stat(filepath.Join(dir, "wal"))
	if fi.Size() > 4*threshold {
		t.Fatalf("wal file is %d bytes after compaction", fi.Size())
	}
}
