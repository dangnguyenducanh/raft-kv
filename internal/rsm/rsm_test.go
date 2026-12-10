package rsm

import (
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/raft"
	"github.com/dangnguyenducanh/raft-kv/internal/storage/simstore"
)

// log is a trivial state machine: it remembers every command it applied.
type log struct{ cmds []string }

func (l *log) Apply(cmd []byte) []byte {
	l.cmds = append(l.cmds, string(cmd))
	return []byte("done:" + string(cmd))
}
func (l *log) Snapshot() []byte {
	var b []byte
	for _, c := range l.cmds {
		b = append(b, c...)
		b = append(b, ';')
	}
	return b
}
func (l *log) Restore(s []byte) error {
	l.cmds = nil
	if len(s) > 0 {
		l.cmds = strings.Split(strings.TrimSuffix(string(s), ";"), ";")
	}
	return nil
}

func newRaft(t *testing.T, peers ...uint64) *raft.Raft {
	t.Helper()
	r, err := raft.New(raft.Config{ID: 1, Peers: peers, ElectionTicks: [2]int{30, 60}, HeartbeatTicks: 5,
		Rand: rand.New(rand.NewPCG(1, 1)), Storage: simstore.New()})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// leader1 returns a one-node cluster that has elected itself.
func leader1(t *testing.T) *raft.Raft {
	r := newRaft(t, 1)
	for i := 0; i < 100 && r.Status().Role != raft.Leader; i++ {
		r.Tick()
	}
	if r.Status().Role != raft.Leader {
		t.Fatal("no leader")
	}
	return r
}

// pump hands every Ready batch to the server in the order the package comment prescribes.
func pump(t *testing.T, r *raft.Raft, s *Server) {
	t.Helper()
	for {
		rd, ok := r.Ready()
		if !ok {
			return
		}
		if rd.Snapshot != nil {
			if err := s.Restore(rd.Snapshot.Data); err != nil {
				t.Fatal(err)
			}
		}
		for _, e := range rd.Committed {
			s.ApplyEntry(e)
		}
		r.Advance(rd)
		if err := s.MaybeCompact(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestReplyComesAfterApply(t *testing.T) {
	r := leader1(t)
	sm := &log{}
	s := New(r, sm, 0)
	pump(t, r, s) // the no-op of the new term
	var got []string
	calls := 0
	s.Submit([]byte("a"), func(res []byte, err Err) {
		calls++
		if err != OK {
			t.Errorf("err %v", err)
		}
		got = append(got, string(res))
	})
	if calls != 0 || s.Waiting() != 1 {
		t.Fatal("replied before the command was applied")
	}
	pump(t, r, s)
	if calls != 1 || got[0] != "done:a" || s.Waiting() != 0 {
		t.Fatalf("calls=%d got=%v waiting=%d", calls, got, s.Waiting())
	}
	pump(t, r, s)
	if calls != 1 {
		t.Fatal("replied twice")
	}
}

func TestSubmitOnFollowerFailsAtOnce(t *testing.T) {
	r := newRaft(t, 1, 2, 3)
	s := New(r, &log{}, 0)
	var err Err = 99
	s.Submit([]byte("a"), func(_ []byte, e Err) { err = e })
	if err != ErrNotLeader || s.Waiting() != 0 {
		t.Fatalf("err=%v waiting=%d", err, s.Waiting())
	}
}

// If the entry that commits at the awaited index belongs to another term, it
// is somebody else's command: the waiting request must not get its result.
func TestOtherTermsEntryAtTheIndex(t *testing.T) {
	r := leader1(t)
	s := New(r, &log{}, 0)
	pump(t, r, s)
	var res []byte
	var err Err = 99
	s.Submit([]byte("mine"), func(r []byte, e Err) { res, err = r, e })
	idx := r.Status().LastIndex
	s.ApplyEntry(&pb.Entry{Index: idx, Term: r.Status().Term + 1, Type: pb.EntryType_ENTRY_COMMAND, Data: []byte("theirs")})
	if err != ErrNotLeader || res != nil {
		t.Fatalf("got result %q err %v for an index that holds another term's entry", res, err)
	}
}

func TestDeposedLeaderAnswersNotLeader(t *testing.T) {
	r := newRaft(t, 1, 2, 3)
	for i := 0; i < 100 && r.Status().Role != raft.Candidate; i++ {
		r.Tick()
	}
	r.Step(&pb.Message{Type: pb.MsgType_VOTE_RESP, From: 2, To: 1, Term: r.Status().Term, VoteGranted: true})
	if r.Status().Role != raft.Leader {
		t.Fatal("not elected")
	}
	s := New(r, &log{}, 0)
	calls := 0
	var err Err
	s.Submit([]byte("a"), func(_ []byte, e Err) { calls++; err = e })
	s.Check()
	if calls != 0 {
		t.Fatal("answered while still leader")
	}
	r.Step(&pb.Message{Type: pb.MsgType_APPEND, From: 3, To: 1, Term: r.Status().Term + 5})
	s.Check()
	if calls != 1 || err != ErrNotLeader {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
	s.Check()
	if calls != 1 {
		t.Fatal("answered twice")
	}
}

func TestCompactsWhenTheLogIsBig(t *testing.T) {
	r := leader1(t)
	sm := &log{}
	s := New(r, sm, 300)
	pump(t, r, s)
	for i := 0; i < 60; i++ {
		s.Submit([]byte("command-with-some-bytes"), func([]byte, Err) {})
		pump(t, r, s)
	}
	st := r.Status()
	if st.Compactions == 0 || st.SnapIndex == 0 {
		t.Fatalf("no compaction: %+v", st)
	}
	if r.LogBytes() > 300+(24+len("command-with-some-bytes"))*2 {
		t.Fatalf("log still %d bytes", r.LogBytes())
	}
	// the snapshot restores a state machine that holds everything up to its index
	other := &log{}
	if err := other.Restore(sm.Snapshot()); err != nil || len(other.cmds) != len(sm.cmds) {
		t.Fatalf("restore: %v, %d vs %d commands", err, len(other.cmds), len(sm.cmds))
	}
}
