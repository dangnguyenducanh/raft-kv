package sim

import (
	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/raft"
	"github.com/dangnguyenducanh/raft-kv/internal/storage"
)

// checker watches the Raft safety properties (SPEC 5.5) after every event of
// every node. The first violation stops the run and is reported with its class.
type checker struct {
	s  *Sim
	ns []*nodeChk

	leaders      map[uint64]uint64  // term -> the leader seen in it
	committed    map[uint64]entryID // index -> entry, recorded when first committed anywhere
	commitTerm   map[uint64]uint64  // index -> term of the node that first saw it committed (the committing leader's term)
	maxCommitted uint64
	hashAt       map[uint64]uint64 // index -> state machine hash after applying it
	lm           map[lmKey]uint64  // (index, term) -> hash of the log prefix ending there
}

type entryID struct{ term, digest uint64 }
type lmKey struct{ idx, term uint64 }

type shEntry struct {
	e     *pb.Entry
	ph    uint64 // prefix hash up to and including this entry
	known bool
}

type nodeChk struct {
	shBase     uint64 // index of the snapshot the shadow starts after
	shadow     []shEntry
	baseHash   uint64
	baseKnown  bool
	lastTerm   uint64
	lastCommit uint64
	leaderTerm uint64 // term in which the node was a leader at the previous check
	lastSnaps  int    // st.SnapsInst and st.Compactions at the previous check
	lastComp   int
}

func newChecker(s *Sim, n int) *checker {
	c := &checker{s: s, leaders: map[uint64]uint64{}, committed: map[uint64]entryID{}, commitTerm: map[uint64]uint64{},
		hashAt: map[uint64]uint64{}, lm: map[lmKey]uint64{}}
	for i := 0; i < n; i++ {
		c.ns = append(c.ns, &nodeChk{})
	}
	return c
}

func mixHash(h uint64, parts ...uint64) uint64 {
	const prime = 1099511628211
	for _, p := range parts {
		h ^= p
		h *= prime
		h ^= h >> 29
	}
	return h
}

// onStart resets the per-life view of a node.
func (c *checker) onStart(n *node) {
	st := n.r.Status()
	*c.ns[n.id-1] = nodeChk{shBase: st.SnapIndex, lastTerm: st.Term, lastCommit: st.Commit, lastSnaps: st.SnapsInst, lastComp: st.Compactions}
	c.rebase(n, c.ns[n.id-1], st)
}

// rebase sets the base hash for a shadow that starts after the snapshot.
func (c *checker) rebase(n *node, nc *nodeChk, st raft.Status) {
	nc.shadow = nil
	nc.shBase = st.SnapIndex
	if st.SnapIndex == 0 {
		nc.baseHash, nc.baseKnown = 0, true
		return
	}
	nc.baseHash, nc.baseKnown = c.lm[lmKey{st.SnapIndex, st.SnapTerm}]
}

func sameEntry(a, b *pb.Entry) bool {
	return a == b || (a.Index == b.Index && a.Term == b.Term && entryDigest(a) == entryDigest(b))
}

// afterEvent runs the per-event invariants for node n.
func (c *checker) afterEvent(n *node) {
	s := c.s
	if !n.up || s.stop {
		return
	}
	st := n.r.Status()
	nc := c.ns[n.id-1]

	// Monotonicity (within one life; across restarts see checkRecovered).
	if st.Term < nc.lastTerm {
		s.violate("Monotonicity", "node %d term went %d -> %d", n.id, nc.lastTerm, st.Term)
		return
	}
	if st.Commit < nc.lastCommit {
		s.violate("Monotonicity", "node %d commitIndex went %d -> %d", n.id, nc.lastCommit, st.Commit)
		return
	}

	// Election safety: at most one leader per term.
	if st.Role == raft.Leader {
		if l, ok := c.leaders[st.Term]; ok && l != n.id {
			s.violate("ElectionSafety", "term %d has two leaders: node %d and node %d", st.Term, l, n.id)
			return
		} else if !ok {
			c.leaders[st.Term] = n.id
			s.leaderTimes = append(s.leaderTimes, s.now)
			s.stats.LeaderTerms++
			s.flt.leaderElected(n)
		}
		if nc.leaderTerm != st.Term {
			c.leaderCompleteness(n, st)
		}
	}

	c.checkLog(n, nc, st)
	if s.stop {
		return
	}
	c.recordCommits(n, nc, st)
	if st.Commit > nc.lastCommit && st.Role == raft.Leader {
		s.flt.leaderCommitted(n, st.Commit)
	}

	if st.Role == raft.Leader {
		nc.leaderTerm = st.Term
	} else {
		nc.leaderTerm = 0
	}
	nc.lastTerm, nc.lastCommit = st.Term, st.Commit
	nc.lastSnaps, nc.lastComp = st.SnapsInst, st.Compactions
}

// leaderCompleteness: a new leader's log holds every entry committed so far.
func (c *checker) leaderCompleteness(n *node, st raft.Status) {
	log := n.r.Log()
	for idx := uint64(1); idx <= c.maxCommitted; idx++ {
		want, ok := c.committed[idx]
		// Leader Completeness covers leaders of terms *after* the entry was
		// committed. A node can win an election of an old term late (its vote
		// responses sat in its queue during a pause) while newer terms already
		// committed more entries; it cannot commit anything itself, so skip those.
		if !ok || c.commitTerm[idx] >= st.Term {
			continue
		}
		switch {
		case idx < st.SnapIndex:
			continue // covered by the snapshot
		case idx == st.SnapIndex:
			if st.SnapTerm != want.term {
				c.s.violate("LeaderCompleteness", "leader %d (term %d): snapshot ends at %d term %d but committed entry has term %d", n.id, st.Term, idx, st.SnapTerm, want.term)
				return
			}
		case idx > st.LastIndex:
			c.s.violate("LeaderCompleteness", "leader %d (term %d) lacks committed entry %d (its last index is %d)", n.id, st.Term, idx, st.LastIndex)
			return
		default:
			e := log[idx-st.SnapIndex-1]
			if (entryID{e.Term, entryDigest(e)}) != want {
				c.s.violate("LeaderCompleteness", "leader %d (term %d) has a different entry at committed index %d (term %d vs %d)", n.id, st.Term, idx, e.Term, want.term)
				return
			}
		}
	}
}

// checkLog compares the node's log with its shadow copy from the previous
// check: that detects truncation of committed entries and of a leader's log,
// and feeds the Log Matching check (same index and term => same prefix).
func (c *checker) checkLog(n *node, nc *nodeChk, st raft.Status) {
	cur := n.r.Log()
	if st.SnapIndex > nc.shBase {
		drop := int(st.SnapIndex - nc.shBase)
		if drop >= len(nc.shadow) || nc.shadow[drop-1].e.Term != st.SnapTerm {
			// snapshot beyond our log, or taken at an entry we do not have
			// (InstallSnapshot discarded the log): start the shadow afresh
			c.rebase(n, nc, st)
		} else {
			e := nc.shadow[drop-1]
			nc.baseHash, nc.baseKnown = e.ph, e.known
			nc.shadow = nc.shadow[drop:]
			nc.shBase = st.SnapIndex
			// Fig.13 rule 6: "If existing log entry has same index and term as
			// snapshot's last included entry, retain log entries following it".
			// An interval with exactly one InstallSnapshot and no local
			// compaction is one message, so nothing else can have shortened the log.
			if st.SnapsInst == nc.lastSnaps+1 && st.Compactions == nc.lastComp && len(nc.shadow) > 0 {
				c.s.stats.SnapSuffixKept++
				if len(cur) < len(nc.shadow) {
					c.s.violate("SnapshotSuffix", "node %d installed a snapshot ending at index %d whose last entry it already had, and dropped the %d log entries after it (Fig.13 rule 6)", n.id, st.SnapIndex, len(nc.shadow)-len(cur))
					return
				}
			}
		}
	} else if st.SnapIndex < nc.shBase {
		c.rebase(n, nc, st) // a restart; onStart normally handles it
	}
	d := 0
	for d < len(nc.shadow) && d < len(cur) && sameEntry(nc.shadow[d].e, cur[d]) {
		d++
	}
	if d < len(nc.shadow) {
		idx := nc.shBase + 1 + uint64(d)
		if idx <= nc.lastCommit {
			c.s.violate("StateMachineSafety", "node %d overwrote committed entry %d (commitIndex %d)", n.id, idx, nc.lastCommit)
			return
		}
		if st.Role == raft.Leader && nc.leaderTerm == st.Term {
			c.s.violate("LeaderAppendOnly", "leader %d changed its own log at index %d in term %d", n.id, idx, st.Term)
			return
		}
		nc.shadow = nc.shadow[:d]
	}
	for i := d; i < len(cur); i++ {
		e := cur[i]
		var prev uint64
		known := true
		if i == 0 {
			prev, known = nc.baseHash, nc.baseKnown
		} else {
			prev, known = nc.shadow[i-1].ph, nc.shadow[i-1].known
		}
		se := shEntry{e: e, known: known}
		if known {
			se.ph = mixHash(prev, e.Index, e.Term, entryDigest(e))
			k := lmKey{e.Index, e.Term}
			if v, ok := c.lm[k]; ok {
				if v != se.ph {
					c.s.violate("LogMatching", "node %d: entry (index %d, term %d) has a different history than another node's entry with the same index and term", n.id, e.Index, e.Term)
					return
				}
			} else {
				c.lm[k] = se.ph
			}
		}
		nc.shadow = append(nc.shadow, se)
	}
}

// recordCommits adds newly committed entries to the global ledger and fails if
// two different entries were committed at one index.
func (c *checker) recordCommits(n *node, nc *nodeChk, st raft.Status) {
	log := n.r.Log()
	for idx := nc.lastCommit + 1; idx <= st.Commit; idx++ {
		if idx <= st.SnapIndex {
			continue
		}
		e := log[idx-st.SnapIndex-1]
		c.commit(n, idx, entryID{e.Term, entryDigest(e)}, st.Term)
	}
}

func (c *checker) commit(n *node, idx uint64, id entryID, term uint64) {
	if prev, ok := c.committed[idx]; ok {
		if prev != id {
			c.s.violate("StateMachineSafety", "two different entries committed at index %d (terms %d and %d), seen at node %d", idx, prev.term, id.term, n.id)
		}
		return
	}
	c.committed[idx] = id
	c.commitTerm[idx] = term
	if idx > c.maxCommitted {
		c.maxCommitted = idx
		c.s.stats.Commits = int(idx)
	}
}

// onApply: the entry a node applies at index i is the committed entry of the
// ledger, and the state machines agree after every applied entry.
func (c *checker) onApply(n *node, e *pb.Entry) {
	c.commit(n, e.Index, entryID{e.Term, entryDigest(e)}, n.r.Status().Term)
	if h, ok := c.hashAt[e.Index]; ok && h != n.appHash {
		c.s.violate("StateMachineSafety", "node %d: state after applying index %d differs from another node's", n.id, e.Index)
		return
	}
	c.hashAt[e.Index] = n.appHash
}

func (c *checker) onRestore(n *node, sr *raft.SnapshotRestore) {
	if prev, ok := c.committed[sr.Index]; ok && prev.term != sr.Term {
		c.s.violate("StateMachineSafety", "node %d: snapshot at %d has term %d, committed entry has term %d", n.id, sr.Index, sr.Term, prev.term)
		return
	}
	if h, ok := c.hashAt[sr.Index]; ok && h != n.appHash {
		c.s.violate("StateMachineSafety", "node %d: snapshot state at %d differs from the state other nodes reached", n.id, sr.Index)
		return
	}
	c.hashAt[sr.Index] = n.appHash
}

// beforeCrash drops durability requirements that were legitimately overtaken
// (an acknowledged entry that the node itself later replaced, or compacted).
func (c *checker) beforeCrash(n *node) {
	for _, idx := range sortedKeys(n.acks) {
		if t, ok := n.r.TermAt(idx); !ok || t != n.acks[idx] {
			delete(n.acks, idx)
		}
	}
}

// checkRecovered: everything a node released before a crash (votes, terms,
// acknowledged log entries) must be in what it recovers. This is Figure 2's
// "updated on stable storage before responding to RPCs", tested from outside.
func (c *checker) checkRecovered(n *node, st storage.State) {
	s := c.s
	if st.Term < n.maxTermReleased {
		s.violate("DurabilityOfAcks", "node %d recovered term %d but had sent messages of term %d", n.id, st.Term, n.maxTermReleased)
		return
	}
	for _, t := range sortedKeys(n.votes) {
		if t == st.Term && st.Vote != n.votes[t] {
			s.violate("DurabilityOfAcks", "node %d recovered votedFor=%d in term %d but had voted for %d", n.id, st.Vote, t, n.votes[t])
			return
		}
		if t < st.Term {
			delete(n.votes, t)
		}
	}
	for _, idx := range sortedKeys(n.acks) {
		if idx <= st.Snap.Index {
			delete(n.acks, idx)
			continue
		}
		off := idx - st.Snap.Index
		if off > uint64(len(st.Entries)) || st.Entries[off-1].Term != n.acks[idx] {
			s.violate("DurabilityOfAcks", "node %d acknowledged index %d (term %d) to a leader but recovered a log ending at %d without it", n.id, idx, n.acks[idx], st.Snap.Index+uint64(len(st.Entries)))
			return
		}
	}
}
