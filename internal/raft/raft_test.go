package raft

import (
	"math/rand/v2"
	"testing"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/storage/simstore"
)

// ---- helpers ---------------------------------------------------------------

func newRaft(t *testing.T, id uint64, peers ...uint64) (*Raft, *simstore.Store) {
	t.Helper()
	st := simstore.New()
	return newRaftOn(t, st, id, peers...), st
}

func newRaftOn(t *testing.T, st *simstore.Store, id uint64, peers ...uint64) *Raft {
	t.Helper()
	r, err := New(Config{
		ID: id, Peers: peers, ElectionTicks: [2]int{10, 20}, HeartbeatTicks: 2,
		Rand: rand.New(rand.NewPCG(1, id)), Storage: st,
	})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func ent(index, term uint64) *pb.Entry {
	return &pb.Entry{Index: index, Term: term, Type: pb.EntryType_ENTRY_COMMAND, Data: []byte{byte(index)}}
}

// seed gives the node a log with the given terms (index 1..n) and currentTerm.
func seed(r *Raft, term uint64, terms ...uint64) {
	var ents []*pb.Entry
	for i, tm := range terms {
		ents = append(ents, ent(uint64(i+1), tm))
	}
	r.term = term
	r.persistHardState()
	r.appendAt(0, ents)
	r.Ready()
}

func drain(r *Raft) []*pb.Message {
	rd, _ := r.Ready()
	r.Advance(rd)
	return rd.Messages
}

func one(t *testing.T, msgs []*pb.Message) *pb.Message {
	t.Helper()
	if len(msgs) != 1 {
		t.Fatalf("want exactly 1 message, got %d: %v", len(msgs), msgs)
	}
	return msgs[0]
}

func termsOf(r *Raft) []uint64 {
	var out []uint64
	for _, e := range r.Log() {
		out = append(out, e.Term)
	}
	return out
}

func eq(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func tickUntilCandidate(r *Raft) {
	for i := 0; i < 100 && r.role != Candidate && r.role != Leader; i++ {
		r.Tick()
	}
}

// ---- RequestVote receiver (Fig.2) -------------------------------------------

func TestRequestVoteRules(t *testing.T) {
	// receiver log: terms [1 1 2] (last index 3, last term 2), currentTerm 2
	cases := []struct {
		name      string
		term      uint64
		votedFor  uint64
		lastIdx   uint64
		lastTerm  uint64
		from      uint64
		wantGrant bool
		wantTerm  uint64
	}{
		{"grant: up to date, nobody voted", 3, 0, 3, 2, 2, true, 3},
		{"grant: candidate has longer log", 3, 0, 5, 2, 2, true, 3},
		{"grant: higher last term, shorter log", 3, 0, 1, 3, 2, true, 3},
		{"reject: same last term but shorter log", 3, 0, 2, 2, 2, false, 3},
		{"reject: lower last term but longer log", 3, 0, 9, 1, 2, false, 3},
		{"reject: stale term", 1, 0, 9, 9, 2, false, 2},
		{"reject: same term, already voted for other", 2, 3, 3, 2, 2, false, 2},
		{"grant again: same term, already voted for this candidate", 2, 2, 3, 2, 2, true, 2},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r, _ := newRaft(t, 1, 1, 2, 3)
			seed(r, 2, 1, 1, 2)
			r.vote = c.votedFor
			r.Step(&pb.Message{Type: pb.MsgType_REQUEST_VOTE, From: c.from, To: 1, Term: c.term,
				LastLogIndex: c.lastIdx, LastLogTerm: c.lastTerm})
			m := one(t, drain(r))
			if m.Type != pb.MsgType_VOTE_RESP || m.VoteGranted != c.wantGrant || m.Term != c.wantTerm {
				t.Fatalf("got %+v, want grant=%v term=%d", m, c.wantGrant, c.wantTerm)
			}
			if c.wantGrant && r.vote != c.from {
				t.Fatalf("votedFor = %d, want %d", r.vote, c.from)
			}
		})
	}
}

func TestVoteIsPersistedBeforeReplyIsReleased(t *testing.T) {
	r, st := newRaft(t, 1, 1, 2, 3)
	r.Step(&pb.Message{Type: pb.MsgType_REQUEST_VOTE, From: 2, To: 1, Term: 5, LastLogIndex: 0, LastLogTerm: 0})
	rd, _ := r.Ready()
	if !rd.Synced || one(t, rd.Messages).VoteGranted != true {
		t.Fatalf("grant must come out of a Ready that synced storage: %+v", rd)
	}
	st.Settle()
	// restart from what is durable: term and vote survive
	st2 := st.Crash(rand.New(rand.NewPCG(1, 1)))
	r2 := newRaftOn(t, st2, 1, 1, 2, 3)
	if r2.term != 5 || r2.vote != 2 {
		t.Fatalf("after restart term=%d vote=%d, want 5 and 2", r2.term, r2.vote)
	}
}

func TestHigherTermMakesLeaderStepDown(t *testing.T) {
	r, _ := newRaft(t, 1, 1, 2, 3)
	tickUntilCandidate(r)
	r.Step(&pb.Message{Type: pb.MsgType_VOTE_RESP, From: 2, To: 1, Term: r.term, VoteGranted: true})
	if r.role != Leader {
		t.Fatal("did not become leader with 2 of 3 votes")
	}
	r.Step(&pb.Message{Type: pb.MsgType_APPEND_RESP, From: 3, To: 1, Term: r.term + 1})
	if r.role != Follower || r.vote != 0 {
		t.Fatalf("role=%v vote=%d, want follower with cleared vote", r.role, r.vote)
	}
}

func TestElectionAndNoopOnWin(t *testing.T) {
	r, _ := newRaft(t, 1, 1, 2, 3)
	seed(r, 1, 1)
	tickUntilCandidate(r)
	msgs := drain(r)
	if r.role != Candidate || r.term != 2 || r.vote != 1 {
		t.Fatalf("role=%v term=%d vote=%d", r.role, r.term, r.vote)
	}
	if len(msgs) != 2 || msgs[0].Type != pb.MsgType_REQUEST_VOTE || msgs[0].LastLogIndex != 1 || msgs[0].LastLogTerm != 1 {
		t.Fatalf("bad RequestVotes: %v", msgs)
	}
	r.Step(&pb.Message{Type: pb.MsgType_VOTE_RESP, From: 2, To: 1, Term: 2, VoteGranted: true})
	if r.role != Leader {
		t.Fatal("not leader")
	}
	// a leader's first entry is a no-op of its own term (Figure 8 / section 8)
	last := r.Log()[len(r.Log())-1]
	if last.Type != pb.EntryType_ENTRY_NOOP || last.Term != 2 || last.Index != 2 {
		t.Fatalf("expected no-op at index 2 term 2, got %+v", last)
	}
}

func TestSingleNodeCommitsByItself(t *testing.T) {
	r, _ := newRaft(t, 1, 1)
	for i := 0; i < 40 && r.role != Leader; i++ {
		r.Tick()
	}
	if r.role != Leader {
		t.Fatal("single node did not elect itself")
	}
	idx, _, ok := r.Propose([]byte("x"))
	if !ok {
		t.Fatal("propose refused")
	}
	rd, _ := r.Ready()
	if r.commit < idx {
		t.Fatalf("commit=%d, want >= %d", r.commit, idx)
	}
	if n := len(rd.Committed); n < 1 || rd.Committed[n-1].Index != idx {
		t.Fatalf("committed entries %v", rd.Committed)
	}
}

// ---- AppendEntries receiver (Fig.2) -------------------------------------------

func appendMsg(term, prevIdx, prevTerm, commit uint64, ents ...*pb.Entry) *pb.Message {
	return &pb.Message{Type: pb.MsgType_APPEND, From: 2, To: 1, Term: term,
		PrevLogIndex: prevIdx, PrevLogTerm: prevTerm, LeaderCommit: commit, Entries: ents}
}

func TestAppendReplyFalseOnStaleTerm(t *testing.T) { // impl. 1
	r, _ := newRaft(t, 1, 1, 2, 3)
	seed(r, 5, 1)
	r.Step(appendMsg(4, 1, 1, 0, ent(2, 4)))
	m := one(t, drain(r))
	if m.Success || m.Term != 5 || r.lastIndex() != 1 {
		t.Fatalf("stale leader must be refused with our term: %+v", m)
	}
}

func TestAppendMismatchHints(t *testing.T) { // impl. 2 + section 5.3 hint
	r, _ := newRaft(t, 1, 1, 2, 3)
	seed(r, 3, 1, 1, 2, 2, 2) // indices 1..5
	// leader thinks we have index 8: log too short -> conflict_index = last+1, no term
	r.Step(appendMsg(3, 8, 3, 0, ent(9, 3)))
	m := one(t, drain(r))
	if m.Success || m.ConflictIndex != 6 || m.ConflictTerm != 0 {
		t.Fatalf("short log hint: %+v", m)
	}
	// term mismatch at index 4: we have term 2 there, and term 2 starts at index 3
	r.Step(appendMsg(3, 4, 3, 0, ent(5, 3)))
	m = one(t, drain(r))
	if m.Success || m.ConflictTerm != 2 || m.ConflictIndex != 3 {
		t.Fatalf("term mismatch hint: %+v", m)
	}
}

func TestAppendTruncatesOnlyOnConflict(t *testing.T) { // impl. 3 and 4
	r, _ := newRaft(t, 1, 1, 2, 3)
	seed(r, 2, 1, 1, 1, 1) // indices 1..4, all term 1
	// new leader of term 3 overwrites from index 3
	r.Step(appendMsg(3, 2, 1, 0, ent(3, 3), ent(4, 3)))
	m := one(t, drain(r))
	if !m.Success || m.MatchIndex != 4 || !eq(termsOf(r), []uint64{1, 1, 3, 3}) {
		t.Fatalf("conflict not resolved: %+v log=%v", m, termsOf(r))
	}
	// a *delayed duplicate* of an older, shorter message must not erase newer entries
	r.Step(appendMsg(3, 2, 1, 0, ent(3, 3)))
	m = one(t, drain(r))
	if !m.Success || m.MatchIndex != 3 || !eq(termsOf(r), []uint64{1, 1, 3, 3}) {
		t.Fatalf("matching prefix truncated the log: %+v log=%v", m, termsOf(r))
	}
}

func TestAppendCommitUsesIndexOfLastNewEntry(t *testing.T) { // impl. 5
	r, _ := newRaft(t, 1, 1, 2, 3)
	seed(r, 2, 1, 1, 1, 1, 1) // we hold 5 entries, the leader's message only covers up to 2
	r.Step(appendMsg(2, 1, 1, 100, ent(2, 1)))
	drain(r)
	if r.commit != 2 { // min(leaderCommit=100, last new entry=2), not lastIndex=5
		t.Fatalf("commit=%d, want 2", r.commit)
	}
}

func TestAppendResetsElectionTimerAndFollowsLeader(t *testing.T) {
	r, _ := newRaft(t, 1, 1, 2, 3)
	tickUntilCandidate(r)
	if r.role != Candidate {
		t.Fatal("setup")
	}
	r.Step(appendMsg(r.term, 0, 0, 0))
	if r.role != Follower || r.lead != 2 || r.electionElapsed != 0 {
		t.Fatalf("role=%v lead=%d elapsed=%d", r.role, r.lead, r.electionElapsed)
	}
}

// ---- leader: Figure 8 commit rule and hint-driven backtracking ---------------

// leaderOf3 makes node 1 the leader of term `term` over a 3-node cluster with
// the log `terms` and returns it with the initial AppendEntries drained.
func leaderOf3(t *testing.T, term uint64, terms ...uint64) *Raft {
	r, _ := newRaft(t, 1, 1, 2, 3)
	seed(r, term-1, terms...)
	tickUntilCandidate(r)
	if r.term != term {
		t.Fatalf("term %d, want %d", r.term, term)
	}
	r.Step(&pb.Message{Type: pb.MsgType_VOTE_RESP, From: 2, To: 1, Term: term, VoteGranted: true})
	if r.role != Leader {
		t.Fatal("not leader")
	}
	drain(r)
	return r
}

func TestFigure8NoCommitOfOldTermByCounting(t *testing.T) {
	// Node 1 leads term 4 with log [1 2] (entry 2 is from term 2) plus its own
	// no-op at index 3. Follower 2 acknowledges index 2: a majority (1 and 2)
	// now stores the term-2 entry, but it must NOT be committed (Figure 8).
	r := leaderOf3(t, 4, 1, 2)
	r.Step(&pb.Message{Type: pb.MsgType_APPEND_RESP, From: 2, To: 1, Term: 4, Success: true, MatchIndex: 2})
	drain(r)
	if r.commit != 0 {
		t.Fatalf("committed an earlier-term entry by counting replicas: commit=%d", r.commit)
	}
	// once the term-4 no-op (index 3) is on a majority, everything before it commits
	r.Step(&pb.Message{Type: pb.MsgType_APPEND_RESP, From: 2, To: 1, Term: 4, Success: true, MatchIndex: 3})
	drain(r)
	if r.commit != 3 {
		t.Fatalf("commit=%d, want 3", r.commit)
	}
}

func TestLeaderCountsItselfOnlyAfterSync(t *testing.T) {
	r, _ := newRaft(t, 1, 1, 2, 3)
	tickUntilCandidate(r)
	r.Step(&pb.Message{Type: pb.MsgType_VOTE_RESP, From: 2, To: 1, Term: r.term, VoteGranted: true})
	// follower acknowledges the no-op before the leader's own Ready/Sync ran
	r.Step(&pb.Message{Type: pb.MsgType_APPEND_RESP, From: 2, To: 1, Term: r.term, Success: true, MatchIndex: 1})
	if r.commit != 0 {
		t.Fatalf("leader committed using its own un-synced entry: commit=%d", r.commit)
	}
	r.Ready() // syncs, now the leader's own copy counts
	if r.commit != 1 {
		t.Fatalf("commit=%d after sync, want 1", r.commit)
	}
}

func TestLeaderBacksUpWithHints(t *testing.T) {
	// leader log terms [1 1 2 2 4] + no-op(5) at index 6. sendAppend moves next
	// forward optimistically, so the retry's prevLogIndex (= next-1) is what we check.
	retryFrom := func(r *Raft, m *pb.Message) uint64 {
		r.next[1] = 7
		r.Step(m)
		for _, o := range drain(r) {
			if o.Type == pb.MsgType_APPEND && o.To == 2 {
				return o.PrevLogIndex + 1
			}
		}
		t.Fatal("no retry sent")
		return 0
	}
	r := leaderOf3(t, 5, 1, 1, 2, 2, 4)
	// follower's conflicting term 3 does not exist in the leader's log: use conflict_index
	if got := retryFrom(r, &pb.Message{Type: pb.MsgType_APPEND_RESP, From: 2, To: 1, Term: 5, ConflictIndex: 3, ConflictTerm: 3}); got != 3 {
		t.Fatalf("retry from %d, want 3 (conflict_index)", got)
	}
	// the conflicting term exists in the leader's log: one past its last entry of that term
	if got := retryFrom(r, &pb.Message{Type: pb.MsgType_APPEND_RESP, From: 2, To: 1, Term: 5, ConflictIndex: 1, ConflictTerm: 2}); got != 5 {
		t.Fatalf("retry from %d, want 5 (after leader's last term-2 entry)", got)
	}
	// never below matchIndex+1
	r.match[1] = 4
	if got := retryFrom(r, &pb.Message{Type: pb.MsgType_APPEND_RESP, From: 2, To: 1, Term: 5, ConflictIndex: 1}); got != 5 {
		t.Fatalf("retry from %d, want 5 (matchIndex+1)", got)
	}
}

func TestLeaderPipelinesAndHeartbeatRepairsLoss(t *testing.T) {
	r := leaderOf3(t, 2)
	// no-op at index 1 was sent in drain() with next advanced optimistically
	if r.next[1] != 2 {
		t.Fatalf("next=%d, want 2", r.next[1])
	}
	r.Propose([]byte("a"))
	r.Propose([]byte("b"))
	msgs := drain(r)
	var toTwo []*pb.Message
	for _, m := range msgs {
		if m.To == 2 && m.Type == pb.MsgType_APPEND {
			toTwo = append(toTwo, m)
		}
	}
	if len(toTwo) != 1 || len(toTwo[0].Entries) != 2 {
		t.Fatalf("two proposals in one Ready must be one batched message: %v", toTwo)
	}
	// follower never answered: after two heartbeats the leader resends from matchIndex+1 = 1
	for i := 0; i < 2*r.cfg.HeartbeatTicks; i++ {
		r.Tick()
	}
	var resent bool
	for _, m := range drain(r) {
		if m.To == 2 && m.Type == pb.MsgType_APPEND && m.PrevLogIndex == 0 && len(m.Entries) == 3 {
			resent = true
		}
	}
	if !resent {
		t.Fatal("heartbeat did not restart replication from matchIndex+1 for a silent follower")
	}
}

// ---- persistence ---------------------------------------------------------------

func TestRestartRestoresTermVoteAndLog(t *testing.T) {
	st := simstore.New()
	r := newRaftOn(t, st, 1, 1, 2, 3)
	r.Step(&pb.Message{Type: pb.MsgType_REQUEST_VOTE, From: 3, To: 1, Term: 7})
	r.Step(appendMsg(7, 0, 0, 0))
	r.Step(&pb.Message{Type: pb.MsgType_APPEND, From: 3, To: 1, Term: 7, Entries: []*pb.Entry{ent(1, 7), ent(2, 7)}})
	drain(r)
	st.Settle()
	r2 := newRaftOn(t, st.Crash(rand.New(rand.NewPCG(9, 9))), 1, 1, 2, 3)
	if r2.term != 7 || r2.vote != 3 || !eq(termsOf(r2), []uint64{7, 7}) {
		t.Fatalf("term=%d vote=%d log=%v", r2.term, r2.vote, termsOf(r2))
	}
	if r2.commit != 0 || r2.role != Follower {
		t.Fatalf("volatile state must restart clean: commit=%d role=%v", r2.commit, r2.role)
	}
}

// ---- snapshots (Fig.13) ----------------------------------------------------------

func TestCompactAndInstallSnapshot(t *testing.T) {
	// a leader with committed+applied entries compacts; a lagging follower gets InstallSnapshot
	r := leaderOf3(t, 2)
	for i := 0; i < 5; i++ {
		r.Propose([]byte{byte(i)})
	}
	drain(r)
	r.Step(&pb.Message{Type: pb.MsgType_APPEND_RESP, From: 2, To: 1, Term: 2, Success: true, MatchIndex: 6})
	rd, _ := r.Ready()
	r.Advance(rd)
	if r.applied != 6 {
		t.Fatalf("applied=%d", r.applied)
	}
	if err := r.Compact(5, []byte("snap")); err != nil {
		t.Fatal(err)
	}
	if err := r.Compact(7, nil); err == nil {
		t.Fatal("compacting beyond applied must fail")
	}
	if r.snapIndex != 5 || len(r.Log()) != 1 {
		t.Fatalf("snapIndex=%d log=%d", r.snapIndex, len(r.Log()))
	}
	// follower 3 needs entry 2, which no longer exists: leader must send a snapshot
	r.next[2] = 2
	r.Step(&pb.Message{Type: pb.MsgType_APPEND_RESP, From: 3, To: 1, Term: 2, ConflictIndex: 2})
	var snap *pb.Message
	for _, m := range drain(r) {
		if m.Type == pb.MsgType_INSTALL_SNAPSHOT {
			snap = m
		}
	}
	if snap == nil || snap.SnapIndex != 5 || string(snap.SnapData) != "snap" {
		t.Fatalf("no InstallSnapshot: %+v", snap)
	}
	// follower side: no matching entry -> discard the whole log (Fig.13 rule 7)
	f, _ := newRaft(t, 3, 1, 2, 3)
	seed(f, 2, 1, 1)
	f.Step(snap)
	rd, _ = f.Ready()
	if rd.Snapshot == nil || rd.Snapshot.Index != 5 || len(f.Log()) != 0 || f.commit != 5 {
		t.Fatalf("snapshot not installed: %+v commit=%d log=%d", rd.Snapshot, f.commit, len(f.Log()))
	}
	if one(t, rd.Messages).MatchIndex != 5 {
		t.Fatal("reply must report the snapshot index")
	}
	// retained-suffix case (Fig.13 rule 6): the log has the snapshot's last entry
	g, _ := newRaft(t, 3, 1, 2, 3)
	seed(g, 2, 1, 2, 2, 2, 2, 2, 2) // 7 entries; entry 5 has term 2 == snapTerm
	g.Step(snap)
	g.Ready()
	if g.snapIndex != 5 || len(g.Log()) != 2 {
		t.Fatalf("suffix must be kept: snapIndex=%d log=%d", g.snapIndex, len(g.Log()))
	}
	// a snapshot older than our commit index is acknowledged but changes nothing
	g.Step(snap)
	if m := one(t, drain(g)); !m.Success || m.MatchIndex != 5 {
		t.Fatalf("stale snapshot reply: %+v", m)
	}
}

func TestRestartAfterCompactionStartsAtSnapshot(t *testing.T) {
	st := simstore.New()
	r := newRaftOn(t, st, 1, 1)
	for r.role != Leader {
		r.Tick()
	}
	for i := 0; i < 4; i++ {
		r.Propose([]byte{byte(i)})
	}
	rd, _ := r.Ready()
	r.Advance(rd)
	if err := r.Compact(3, []byte("S")); err != nil {
		t.Fatal(err)
	}
	r.Ready()
	st.Settle()
	r2 := newRaftOn(t, st.Crash(rand.New(rand.NewPCG(1, 2))), 1, 1)
	rd2, _ := r2.Ready()
	if rd2.Snapshot == nil || rd2.Snapshot.Index != 3 || string(rd2.Snapshot.Data) != "S" || r2.lastIndex() != 5 {
		t.Fatalf("restart: snapshot=%+v last=%d", rd2.Snapshot, r2.lastIndex())
	}
}
