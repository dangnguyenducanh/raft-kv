// Package raft is my implementation of the Raft consensus algorithm from the
// paper "In Search of an Understandable Consensus Algorithm" (Ongaro and
// Ousterhout, USENIX ATC 2014; extended version raft.pdf), Figure 2 plus the
// snapshot rules of Figure 13.
//
// The core is a deterministic state machine that is driven from outside:
//
//	Tick()      one unit of time passed
//	Step(m)     a message arrived
//	Propose(b)  the application wants b replicated (leader only)
//	Compact(i)  the application has a snapshot covering applied entries <= i
//	Ready()     collect what must be sent / applied, after making the buffered
//	            storage writes durable
//	Advance(rd) the application applied rd
//
// There are no goroutines, no clock and no global randomness in here, so the
// same code runs under the virtual clock of the simulator (one seed replays
// bit for bit) and under real goroutines and gRPC in production.
//
// Comments of the form "Fig.2 X" name the rule of the paper's Figure 2 that
// the code implements; "Fig.13" is InstallSnapshot.
package raft

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/storage"
)

type Role uint8

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string { return [...]string{"follower", "candidate", "leader"}[r] }

// maxInflight is how far (in entries) a leader sends ahead of what a follower
// has acknowledged. Beyond it the leader waits for acknowledgements; lost
// messages are repaired by the heartbeat, which restarts from matchIndex+1.
const maxInflight = 1024

// maxMsgsPerReady bounds the pipelined AppendEntries messages one Ready
// produces for one follower.
const maxMsgsPerReady = 4

type Config struct {
	ID    uint64
	Peers []uint64 // sorted, unique, includes ID
	// ElectionTicks is [lo, hi): the election timeout is drawn uniformly from
	// it every time the timer is reset.
	ElectionTicks    [2]int
	HeartbeatTicks   int
	MaxEntriesPerMsg int
	MaxBytesPerMsg   int
	Rand             *rand.Rand
	Storage          storage.Storage
}

// SnapshotRestore tells the application to replace its state by a snapshot.
type SnapshotRestore struct {
	Index, Term uint64
	Data        []byte
}

// Ready is one batch of work for the host.
type Ready struct {
	// Snapshot, if set, must be restored before Committed is applied.
	Snapshot *SnapshotRestore
	// Committed are the newly committed entries, in order; the application
	// applies them and then calls Advance.
	Committed []*pb.Entry
	// Messages may be sent only after Ready returned: everything they depend
	// on is already durable (persist-before-respond).
	Messages []*pb.Message
	// Synced is true if Storage.Sync was called for this batch. A host that
	// models fsync latency holds the batch back for that long.
	Synced bool
	// Early is only ever true under mutant M5: it tells the host to release
	// Messages without waiting for the fsync to finish.
	Early bool
}

type Status struct {
	ID          uint64
	Role        Role
	Term        uint64
	Lead        uint64
	Commit      uint64
	Applied     uint64
	SnapIndex   uint64
	SnapTerm    uint64
	LastIndex   uint64
	Vote        uint64
	Elections   int // campaigns started
	Won         int // elections won
	SnapsSent   int
	SnapsInst   int // snapshots installed from a leader
	Compactions int
}

type Raft struct {
	id    uint64
	peers []uint64
	self  int // index of id in peers
	cfg   Config
	rnd   *rand.Rand
	st    storage.Storage

	// Persistent state (Fig.2 "Persistent state on all servers").
	term uint64
	vote uint64
	log  []*pb.Entry // entries snapIndex+1 ...
	// snapshot (Fig.13)
	snapIndex, snapTerm uint64
	snapData            []byte

	// Volatile state on all servers (Fig.2).
	commit  uint64
	handed  uint64 // committed entries up to here were returned by Ready
	applied uint64 // entries up to here were reported applied via Advance
	role    Role
	lead    uint64

	electionElapsed  int
	electionTimeout  int
	heartbeatElapsed int
	ticks            int

	// Candidate state.
	granted []bool

	// Leader state (Fig.2 "Volatile state on leaders").
	next       []uint64
	match      []uint64
	acked      []bool   // got an AppendEntries response since the last heartbeat
	sentCommit []uint64 // leader_commit value last sent to each follower
	snapSent   []int    // tick of the last InstallSnapshot sent to each follower (0 = never)
	replicate  bool     // new entries or a new commit index to push out
	durable    uint64   // highest log index known to be on stable storage

	dirty       bool
	pendingSnap *SnapshotRestore
	msgs        []*pb.Message

	stats Status
}

func New(cfg Config) (*Raft, error) {
	if cfg.Storage == nil || cfg.Rand == nil {
		return nil, errors.New("raft: Storage and Rand are required")
	}
	if !slices.IsSorted(cfg.Peers) || len(cfg.Peers) == 0 {
		return nil, errors.New("raft: Peers must be sorted and non-empty")
	}
	self, found := slices.BinarySearch(cfg.Peers, cfg.ID)
	if !found {
		return nil, errors.New("raft: Peers must include ID")
	}
	if cfg.ElectionTicks[0] <= cfg.HeartbeatTicks || cfg.ElectionTicks[1] <= cfg.ElectionTicks[0] || cfg.HeartbeatTicks <= 0 {
		return nil, errors.New("raft: need 0 < HeartbeatTicks < ElectionTicks[0] < ElectionTicks[1]")
	}
	if cfg.MaxEntriesPerMsg <= 0 {
		cfg.MaxEntriesPerMsg = 256
	}
	if cfg.MaxBytesPerMsg <= 0 {
		cfg.MaxBytesPerMsg = 1 << 20
	}
	s, err := cfg.Storage.Load()
	if err != nil {
		return nil, fmt.Errorf("raft: load storage: %w", err)
	}
	n := len(cfg.Peers)
	r := &Raft{
		id: cfg.ID, peers: cfg.Peers, self: self, cfg: cfg, rnd: cfg.Rand, st: cfg.Storage,
		term: s.Term, vote: s.Vote, log: s.Entries,
		snapIndex: s.Snap.Index, snapTerm: s.Snap.Term, snapData: s.SnapData,
		granted: make([]bool, n),
		next:    make([]uint64, n), match: make([]uint64, n), acked: make([]bool, n),
		sentCommit: make([]uint64, n), snapSent: make([]int, n),
	}
	// The commit index is volatile: after a restart it is only known to be at
	// least the snapshot index. Committed entries are re-learned from the
	// leader and re-applied (the application must apply idempotently by index).
	r.commit, r.handed, r.applied = r.snapIndex, r.snapIndex, r.snapIndex
	if r.snapIndex > 0 {
		r.pendingSnap = &SnapshotRestore{Index: r.snapIndex, Term: r.snapTerm, Data: r.snapData}
	}
	r.durable = r.lastIndex()
	r.resetElectionTimer()
	return r, nil
}

// ---- log helpers ----------------------------------------------------------

func (r *Raft) lastIndex() uint64 { return r.snapIndex + uint64(len(r.log)) }

// termAt returns the term of the entry at index i. ok is false if i is outside
// the log (compacted away or not yet written). Index 0 has term 0.
func (r *Raft) termAt(i uint64) (uint64, bool) {
	if i == r.snapIndex {
		return r.snapTerm, true
	}
	if i < r.snapIndex || i > r.lastIndex() {
		return 0, false
	}
	return r.log[i-r.snapIndex-1].Term, true
}

func (r *Raft) lastTerm() uint64 {
	t, _ := r.termAt(r.lastIndex())
	return t
}

// slice returns the entries lo..hi inclusive (lo > snapIndex).
func (r *Raft) slice(lo, hi uint64) []*pb.Entry {
	return r.log[lo-r.snapIndex-1 : hi-r.snapIndex]
}

// appendAt makes ents the log after prev: drop everything after prev, append.
func (r *Raft) appendAt(prev uint64, ents []*pb.Entry) {
	keep := prev - r.snapIndex
	if uint64(len(r.log)) > keep {
		r.log = r.log[:keep:keep] // cap trick: never write into a shared backing array
		if r.durable > prev {
			r.durable = prev // truncated entries are no longer durable
		}
	}
	r.log = append(r.log, ents...)
	r.st.Append(prev, ents)
	r.dirty = true
}

func (r *Raft) persistHardState() {
	term, vote := r.term, r.vote
	if Mutant == "M1" {
		vote = 0 // mutant M1: votedFor is not persisted
	}
	if Mutant == "M2" {
		term = 0 // mutant M2: currentTerm is not persisted
	}
	r.st.SetHardState(term, vote)
	r.dirty = true
}

func (r *Raft) quorum() int { return len(r.peers)/2 + 1 }

func (r *Raft) peerIndex(id uint64) int {
	i, ok := slices.BinarySearch(r.peers, id)
	if !ok {
		return -1
	}
	return i
}

func (r *Raft) resetElectionTimer() {
	r.electionElapsed = 0
	lo, hi := r.cfg.ElectionTicks[0], r.cfg.ElectionTicks[1]
	r.electionTimeout = lo + r.rnd.IntN(hi-lo)
}

func (r *Raft) send(m *pb.Message) {
	m.From = r.id
	r.msgs = append(r.msgs, m)
}

// ---- role changes ---------------------------------------------------------

// becomeFollower: Fig.2 "All Servers" rule 2 (term T > currentTerm: set
// currentTerm = T, convert to follower, forget the vote) and Fig.2
// "Candidates" (AppendEntries from a new leader: convert to follower).
func (r *Raft) becomeFollower(term, lead uint64) {
	if term > r.term {
		r.term = term
		r.vote = 0
		r.persistHardState()
	}
	if r.role != Follower {
		r.resetElectionTimer()
	}
	r.role = Follower
	r.lead = lead
}

// campaign: Fig.2 "Candidates" (on conversion to candidate, start election).
func (r *Raft) campaign() {
	r.stats.Elections++
	r.term++             // increment currentTerm
	r.vote = r.id        // vote for self
	r.persistHardState() // persisted before any RequestVote leaves (Ready syncs first)
	r.role = Candidate
	r.lead = 0
	r.resetElectionTimer() // reset election timer
	for i := range r.granted {
		r.granted[i] = false
	}
	r.granted[r.self] = true
	if r.quorum() == 1 {
		r.becomeLeader()
		return
	}
	for i, p := range r.peers { // send RequestVote RPCs to all other servers
		if i == r.self {
			continue
		}
		r.send(&pb.Message{
			Type: pb.MsgType_REQUEST_VOTE, To: p, Term: r.term,
			LastLogIndex: r.lastIndex(), LastLogTerm: r.lastTerm(),
		})
	}
}

// becomeLeader: Fig.2 "Leaders" (upon election: initialize nextIndex and
// matchIndex, send initial empty AppendEntries) plus the no-op entry of
// section 8 / Figure 8: a leader may only commit entries of its own term by
// counting replicas, so it appends one at once to commit earlier entries
// indirectly and quickly.
func (r *Raft) becomeLeader() {
	r.stats.Won++
	r.role = Leader
	r.lead = r.id
	last := r.lastIndex()
	for i := range r.peers {
		r.next[i] = last + 1 // initialised to leader last log index + 1
		r.match[i] = 0       // initialised to 0
		r.acked[i] = true
		r.sentCommit[i] = 0
		r.snapSent[i] = 0
	}
	r.heartbeatElapsed = 0
	r.appendAt(last, []*pb.Entry{{Index: last + 1, Term: r.term, Type: pb.EntryType_ENTRY_NOOP}})
	r.replicate = true
}

// ---- inputs ---------------------------------------------------------------

// Tick advances the logical clock by one tick.
func (r *Raft) Tick() {
	r.ticks++
	if r.role == Leader {
		// Fig.2 "Leaders": send heartbeats (empty AppendEntries) during idle periods.
		r.heartbeatElapsed++
		if r.heartbeatElapsed >= r.cfg.HeartbeatTicks {
			r.heartbeatElapsed = 0
			r.heartbeat()
		}
		return
	}
	// Fig.2 "Followers" rule 2 / "Candidates": no word from a leader or a
	// granted vote for a whole election timeout: start an election.
	r.electionElapsed++
	if r.electionElapsed >= r.electionTimeout {
		r.campaign()
	}
}

// Propose appends a command to the leader's log. It returns the index and term
// the command will have if it commits. Fig.2 "Leaders": if command received
// from client, append entry to local log (respond after entry applied).
func (r *Raft) Propose(data []byte) (index, term uint64, ok bool) {
	if r.role != Leader {
		return 0, 0, false
	}
	index = r.lastIndex() + 1
	r.appendAt(index-1, []*pb.Entry{{Index: index, Term: r.term, Type: pb.EntryType_ENTRY_COMMAND, Data: data}})
	r.replicate = true
	return index, r.term, true
}

// Step feeds one received message to the state machine.
func (r *Raft) Step(m *pb.Message) {
	if m.To != r.id || r.peerIndex(m.From) < 0 || m.From == r.id {
		return
	}
	switch {
	case m.Term > r.term:
		// Fig.2 All Servers rule 2.
		lead := uint64(0)
		if m.Type == pb.MsgType_APPEND || m.Type == pb.MsgType_INSTALL_SNAPSHOT {
			lead = m.From
		}
		r.becomeFollower(m.Term, lead)
	case m.Term < r.term:
		// Fig.2 RequestVote/AppendEntries receiver rule 1: reply with currentTerm
		// so the sender can update itself. Stale responses are ignored.
		switch m.Type {
		case pb.MsgType_REQUEST_VOTE:
			r.send(&pb.Message{Type: pb.MsgType_VOTE_RESP, To: m.From, Term: r.term})
		case pb.MsgType_APPEND:
			r.send(&pb.Message{Type: pb.MsgType_APPEND_RESP, To: m.From, Term: r.term})
		case pb.MsgType_INSTALL_SNAPSHOT:
			r.send(&pb.Message{Type: pb.MsgType_INSTALL_SNAPSHOT_RESP, To: m.From, Term: r.term})
		}
		return
	}
	switch m.Type {
	case pb.MsgType_REQUEST_VOTE:
		r.handleRequestVote(m)
	case pb.MsgType_VOTE_RESP:
		r.handleVoteResp(m)
	case pb.MsgType_APPEND:
		r.handleAppend(m)
	case pb.MsgType_APPEND_RESP:
		r.handleAppendResp(m)
	case pb.MsgType_INSTALL_SNAPSHOT:
		r.handleInstallSnapshot(m)
	case pb.MsgType_INSTALL_SNAPSHOT_RESP:
		r.handleSnapshotResp(m)
	}
}

// ---- RequestVote ----------------------------------------------------------

func (r *Raft) handleRequestVote(m *pb.Message) {
	// Fig.2 RequestVote receiver impl. 1 (term < currentTerm) was handled in Step.
	// Fig.2 RequestVote receiver impl. 2: if votedFor is null or candidateId,
	// and candidate's log is at least as up-to-date as receiver's log, grant
	// vote (section 5.4.1: compare the term of the last entries, then length).
	canVote := r.vote == 0 || r.vote == m.From
	upToDate := m.LastLogTerm > r.lastTerm() ||
		(m.LastLogTerm == r.lastTerm() && m.LastLogIndex >= r.lastIndex())
	if Mutant == "M6" {
		upToDate = true // mutant M6: vote granted without the up-to-date check
	}
	grant := canVote && upToDate
	if grant {
		r.vote = m.From
		r.persistHardState()   // durable before the reply leaves (Ready syncs first)
		r.resetElectionTimer() // a granted vote counts as hearing from a viable candidate
	}
	r.send(&pb.Message{Type: pb.MsgType_VOTE_RESP, To: m.From, Term: r.term, VoteGranted: grant})
}

func (r *Raft) handleVoteResp(m *pb.Message) {
	if r.role != Candidate { // late response after winning or losing
		return
	}
	i := r.peerIndex(m.From)
	if m.VoteGranted {
		r.granted[i] = true
	}
	votes := 0
	for _, g := range r.granted {
		if g {
			votes++
		}
	}
	// Fig.2 Candidates: if votes received from majority of servers: become leader.
	if votes >= r.quorum() {
		r.becomeLeader()
	}
}

// ---- AppendEntries --------------------------------------------------------

func (r *Raft) handleAppend(m *pb.Message) {
	// Fig.2 AppendEntries receiver impl. 1 (term < currentTerm) was handled in Step.
	// Fig.2 Candidates: if AppendEntries RPC received from new leader (term >=
	// currentTerm): convert to follower. Fig.2 Followers rule 2: this valid
	// message resets the election timer.
	if r.role != Follower {
		r.becomeFollower(r.term, m.From)
	}
	r.lead = m.From
	r.electionElapsed = 0

	prev, prevTerm, ents := m.PrevLogIndex, m.PrevLogTerm, m.Entries
	lastNew := prev + uint64(len(ents)) // index of the last new entry (impl. 5)

	for i, e := range ents { // malformed message, not a protocol event
		if e.Index != prev+1+uint64(i) {
			return
		}
	}

	if prev < r.snapIndex {
		// Entries at or below our snapshot are committed, hence identical in
		// every log (Leader Completeness): skip them.
		skip := r.snapIndex - prev
		if skip >= uint64(len(ents)) {
			r.send(&pb.Message{Type: pb.MsgType_APPEND_RESP, To: m.From, Term: r.term, Success: true, MatchIndex: r.snapIndex})
			return
		}
		ents = ents[skip:]
		prev, prevTerm = r.snapIndex, r.snapTerm
	}

	// Fig.2 AppendEntries receiver impl. 2: reply false if log doesn't contain
	// an entry at prevLogIndex whose term matches prevLogTerm. The reply
	// carries a hint so the leader can back up a whole term at a time
	// (section 5.3, the optimisation mentioned there).
	if t, ok := r.termAt(prev); !ok || t != prevTerm {
		resp := &pb.Message{Type: pb.MsgType_APPEND_RESP, To: m.From, Term: r.term}
		if prev > r.lastIndex() {
			resp.ConflictIndex = r.lastIndex() + 1
		} else {
			resp.ConflictTerm = t
			ci := prev
			for ci-1 > r.snapIndex {
				if pt, _ := r.termAt(ci - 1); pt != t {
					break
				}
				ci--
			}
			resp.ConflictIndex = ci
		}
		r.send(resp)
		return
	}

	// Fig.2 AppendEntries receiver impl. 3 and 4: if an existing entry
	// conflicts with a new one (same index, different terms) delete the
	// existing entry and all that follow it; append any new entries not
	// already in the log. Only a real conflict truncates: a delayed or
	// duplicated message that matches what we have must not erase newer entries.
	appendFrom := len(ents)
	for i, e := range ents {
		idx := prev + 1 + uint64(i)
		if idx > r.lastIndex() {
			appendFrom = i
			break
		}
		if t, _ := r.termAt(idx); t != e.Term {
			appendFrom = i
			break
		}
	}
	if Mutant == "M4" && len(ents) > 0 {
		appendFrom = 0 // mutant M4: truncate after prev on every AppendEntries, match or not
	}
	if appendFrom < len(ents) {
		r.appendAt(prev+uint64(appendFrom), ents[appendFrom:])
	}

	// Fig.2 AppendEntries receiver impl. 5: if leaderCommit > commitIndex, set
	// commitIndex = min(leaderCommit, index of last new entry).
	if m.LeaderCommit > r.commit {
		c := min(m.LeaderCommit, lastNew)
		if c > r.commit {
			r.commit = c
		}
	}
	r.send(&pb.Message{Type: pb.MsgType_APPEND_RESP, To: m.From, Term: r.term, Success: true, MatchIndex: lastNew})
}

func (r *Raft) handleAppendResp(m *pb.Message) {
	if r.role != Leader {
		return
	}
	i := r.peerIndex(m.From)
	r.acked[i] = true
	if m.Success {
		// Fig.2 Leaders: if successful, update nextIndex and matchIndex for follower.
		if m.MatchIndex > r.lastIndex() {
			return // cannot be: ignore garbage
		}
		if m.MatchIndex > r.match[i] {
			r.match[i] = m.MatchIndex
		}
		if r.next[i] < m.MatchIndex+1 {
			r.next[i] = m.MatchIndex + 1
		}
		if r.maybeCommit() {
			r.replicate = true
		}
		if r.next[i] <= r.lastIndex() {
			r.replicate = true
		}
		return
	}
	// Fig.2 Leaders: if AppendEntries fails because of log inconsistency,
	// decrement nextIndex and retry. Here: jump using the follower's hint,
	// never below matchIndex+1 (those entries are known to match).
	nx := m.ConflictIndex
	if m.ConflictTerm != 0 {
		// one past the leader's last entry with that term, if it has one
		for k := r.lastIndex(); k > r.snapIndex; k-- {
			t, _ := r.termAt(k)
			if t == m.ConflictTerm {
				nx = k + 1
				break
			}
			if t < m.ConflictTerm {
				break
			}
		}
	}
	nx = max(nx, r.match[i]+1, 1)
	nx = min(nx, r.lastIndex()+1)
	r.next[i] = nx
	r.sendAppend(i)
}

// maybeCommit implements Fig.2 Leaders, last bullet: if there exists N such
// that N > commitIndex, a majority of matchIndex[i] >= N, and log[N].term ==
// currentTerm: set commitIndex = N. The term condition is the Figure 8 /
// section 5.4.2 rule. The leader counts itself only up to its durable index.
func (r *Raft) maybeCommit() bool {
	idx := make([]uint64, len(r.peers))
	for i := range r.peers {
		if i == r.self {
			idx[i] = r.durable
		} else {
			idx[i] = r.match[i]
		}
	}
	slices.Sort(idx)
	n := idx[len(idx)-r.quorum()] // largest N that a majority has reached
	if n <= r.commit {
		return false
	}
	t, ok := r.termAt(n)
	if !ok {
		return false
	}
	if t != r.term && Mutant != "M3" { // mutant M3: commit older-term entries by counting replicas
		return false
	}
	r.commit = n
	return true
}

// ---- leader replication ---------------------------------------------------

// heartbeat is Fig.2 "Leaders" rule 1: periodic AppendEntries to every
// follower. A follower that has not answered since the last heartbeat may have
// lost messages we optimistically counted as sent, so restart from what it is
// known to have (matchIndex+1); all handlers are idempotent so duplicates are
// harmless.
func (r *Raft) heartbeat() {
	for i := range r.peers {
		if i == r.self {
			continue
		}
		if !r.acked[i] && r.match[i] < r.lastIndex() && r.next[i] > r.match[i]+1 {
			r.next[i] = r.match[i] + 1
		}
		r.acked[i] = false
		r.sendAppend(i)
	}
}

// sendAppend sends one AppendEntries (possibly empty) or, if the follower
// needs entries that were compacted away, an InstallSnapshot.
func (r *Raft) sendAppend(i int) {
	nx := r.next[i]
	if nx <= r.snapIndex {
		r.sendSnapshot(i)
		return
	}
	prev := nx - 1
	prevTerm, _ := r.termAt(prev)
	var ents []*pb.Entry
	last := r.lastIndex()
	if nx <= last && nx-r.match[i]-1 < maxInflight {
		hi, size := nx-1, 0
		for hi < last && int(hi-nx+1) < r.cfg.MaxEntriesPerMsg {
			e := r.log[hi+1-r.snapIndex-1]
			if size > 0 && size+storage.EntrySize(e) > r.cfg.MaxBytesPerMsg {
				break
			}
			size += storage.EntrySize(e)
			hi++
		}
		ents = append(ents, r.slice(nx, hi)...)
	}
	r.send(&pb.Message{
		Type: pb.MsgType_APPEND, To: r.peers[i], Term: r.term,
		PrevLogIndex: prev, PrevLogTerm: prevTerm, Entries: ents, LeaderCommit: r.commit,
	})
	r.sentCommit[i] = r.commit
	if len(ents) > 0 {
		r.next[i] = ents[len(ents)-1].Index + 1 // pipelining: assume it arrives
	}
}

// broadcast pushes new entries and the commit index to every follower. It
// sends only when there is something new to say: entries inside the window, the
// commit index, or a snapshot (rate limited inside sendSnapshot). A follower
// whose window is full is not sent empty messages; the heartbeat covers it.
func (r *Raft) broadcast() {
	for i := range r.peers {
		if i == r.self {
			continue
		}
		for k := 0; k < maxMsgsPerReady; k++ {
			if !r.somethingToSend(i) {
				break
			}
			before := r.next[i]
			r.sendAppend(i)
			if r.next[i] == before { // nothing new was sent (empty or snapshot): stop
				break
			}
		}
	}
}

// somethingToSend: follower i needs entries that fit in its window, the leader's
// commit index, or a snapshot.
func (r *Raft) somethingToSend(i int) bool {
	nx := r.next[i]
	switch {
	case nx <= r.snapIndex:
		return true // needs a snapshot; sendSnapshot limits the rate
	case nx <= r.lastIndex() && nx-r.match[i]-1 < maxInflight:
		return true
	}
	return r.sentCommit[i] < r.commit
}

// ---- InstallSnapshot (Fig.13, single chunk) -------------------------------

func (r *Raft) sendSnapshot(i int) {
	if r.snapSent[i] != 0 && r.ticks-r.snapSent[i] < 2*r.cfg.HeartbeatTicks {
		return // one is probably still in flight
	}
	r.snapSent[i] = r.ticks
	r.stats.SnapsSent++
	r.send(&pb.Message{
		Type: pb.MsgType_INSTALL_SNAPSHOT, To: r.peers[i], Term: r.term,
		SnapIndex: r.snapIndex, SnapTerm: r.snapTerm, SnapData: r.snapData,
	})
}

func (r *Raft) handleInstallSnapshot(m *pb.Message) {
	// Fig.13 rule 1 (term < currentTerm) was handled in Step.
	if r.role != Follower {
		r.becomeFollower(r.term, m.From)
	}
	r.lead = m.From
	r.electionElapsed = 0
	if m.SnapIndex <= r.commit {
		// Everything the snapshot covers is already committed here: nothing to
		// install, but tell the leader how far we are (those entries match its log).
		r.send(&pb.Message{Type: pb.MsgType_INSTALL_SNAPSHOT_RESP, To: m.From, Term: r.term, Success: true, MatchIndex: m.SnapIndex})
		return
	}
	// Fig.13 rules 6 and 7: if an existing log entry has the same index and
	// term as the snapshot's last included entry, retain the entries following
	// it; otherwise discard the entire log.
	keep := false
	if t, ok := r.termAt(m.SnapIndex); ok && t == m.SnapTerm && Mutant != "M8" {
		keep = true
	}
	// Fig.13 rules 5, 8: save snapshot, reset state machine using it
	// (surfaced through Ready.Snapshot).
	r.st.SaveSnapshot(storage.SnapMeta{Index: m.SnapIndex, Term: m.SnapTerm}, m.SnapData, keep)
	r.dirty = true
	if keep {
		r.log = append([]*pb.Entry(nil), r.log[m.SnapIndex-r.snapIndex:]...)
	} else {
		r.log = nil
	}
	r.snapIndex, r.snapTerm, r.snapData = m.SnapIndex, m.SnapTerm, m.SnapData
	r.durable = min(r.durable, r.lastIndex()) // what was dropped is no longer ours; Ready re-syncs
	r.commit, r.handed = r.snapIndex, r.snapIndex
	r.pendingSnap = &SnapshotRestore{Index: m.SnapIndex, Term: m.SnapTerm, Data: m.SnapData}
	r.stats.SnapsInst++
	r.send(&pb.Message{Type: pb.MsgType_INSTALL_SNAPSHOT_RESP, To: m.From, Term: r.term, Success: true, MatchIndex: m.SnapIndex})
}

func (r *Raft) handleSnapshotResp(m *pb.Message) {
	if r.role != Leader || !m.Success {
		return
	}
	i := r.peerIndex(m.From)
	r.acked[i] = true
	if m.MatchIndex > r.lastIndex() {
		return
	}
	if m.MatchIndex > r.match[i] {
		r.match[i] = m.MatchIndex
	}
	if r.next[i] < m.MatchIndex+1 {
		r.next[i] = m.MatchIndex + 1
	}
	r.snapSent[i] = 0
	if r.maybeCommit() || r.next[i] <= r.lastIndex() {
		r.replicate = true
	}
}

// Compact discards the log through index after the application took a snapshot
// of its state with everything up to index applied (section 7: each server
// takes snapshots independently, covering only committed entries).
func (r *Raft) Compact(index uint64, snapshot []byte) error {
	if index > r.applied || index > r.commit {
		return fmt.Errorf("raft: compact %d beyond applied %d / commit %d", index, r.applied, r.commit)
	}
	if index <= r.snapIndex {
		return nil // nothing new
	}
	term, _ := r.termAt(index)
	r.st.SaveSnapshot(storage.SnapMeta{Index: index, Term: term}, snapshot, true)
	r.dirty = true
	r.log = append([]*pb.Entry(nil), r.log[index-r.snapIndex:]...)
	r.snapIndex, r.snapTerm, r.snapData = index, term, snapshot
	r.stats.Compactions++
	return nil
}

// ---- outputs --------------------------------------------------------------

// Ready returns the work that accumulated since the last call. It first makes
// every buffered storage write durable (one Sync for the whole batch), and
// only then releases messages and committed entries: Fig.2 "Persistent state
// on all servers ... Updated on stable storage before responding to RPCs".
func (r *Raft) Ready() (Ready, bool) {
	var rd Ready
	if r.dirty {
		if err := r.st.Sync(); err != nil {
			// A failed fsync means we no longer know what is on disk; the only
			// safe reaction is to stop (fail-stop), never to keep answering.
			panic(fmt.Sprintf("raft %d: storage sync failed: %v", r.id, err))
		}
		r.dirty = false
		rd.Synced = true
		rd.Early = Mutant == "M5" // mutant M5: the host releases messages before the fsync completes
		r.durable = r.lastIndex()
		if r.role == Leader && r.maybeCommit() {
			r.replicate = true
		}
	}
	if r.role == Leader && (r.replicate || r.commitNotSent()) {
		r.replicate = false
		r.broadcast()
	}
	rd.Messages, r.msgs = r.msgs, nil
	if r.handed < r.commit {
		rd.Committed = append(rd.Committed, r.slice(r.handed+1, r.commit)...)
		r.handed = r.commit
	}
	rd.Snapshot, r.pendingSnap = r.pendingSnap, nil
	return rd, rd.Synced || len(rd.Messages) > 0 || len(rd.Committed) > 0 || rd.Snapshot != nil
}

// commitNotSent: some follower that is not waiting for a snapshot has not been
// told the current commit index. (A follower that needs a snapshot learns it
// from the snapshot path; counting it here would make every Ready send again.)
func (r *Raft) commitNotSent() bool {
	for i := range r.peers {
		if i != r.self && r.next[i] > r.snapIndex && r.sentCommit[i] < r.commit {
			return true
		}
	}
	return false
}

// Advance tells the core that the application applied rd.
func (r *Raft) Advance(rd Ready) {
	if n := len(rd.Committed); n > 0 {
		r.applied = max(r.applied, rd.Committed[n-1].Index)
	}
	if rd.Snapshot != nil {
		r.applied = max(r.applied, rd.Snapshot.Index)
	}
}

// ---- read-only views (simulator, tests, status endpoints) -----------------

func (r *Raft) Status() Status {
	s := r.stats
	s.ID, s.Role, s.Term, s.Lead = r.id, r.role, r.term, r.lead
	s.Commit, s.Applied, s.SnapIndex, s.SnapTerm = r.commit, r.applied, r.snapIndex, r.snapTerm
	s.LastIndex, s.Vote = r.lastIndex(), r.vote
	return s
}

// Log returns the retained entries (index snapIndex+1 ...). Callers must not
// modify them.
func (r *Raft) Log() []*pb.Entry { return r.log }

// TermAt exposes termAt for checkers.
func (r *Raft) TermAt(i uint64) (uint64, bool) { return r.termAt(i) }

// LogBytes is the retained log size according to storage.
func (r *Raft) LogBytes() int { return r.st.LogBytes() }
