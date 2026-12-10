package sim

import (
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"slices"

	"github.com/dangnguyenducanh/raft-kv/internal/kv"
	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/raft"
	"github.com/dangnguyenducanh/raft-kv/internal/rsm"
	"github.com/dangnguyenducanh/raft-kv/internal/storage/simstore"
)

const tickPeriod = 10 * Millisecond

// node is one simulated replica: a Raft core on a simulated disk, plus a toy
// state machine (a hash chain over the applied entries) so that "the same
// entries were applied in the same order" is checkable without a KV yet.
type node struct {
	s     *Sim
	id    uint64
	store *simstore.Store
	r     *raft.Raft

	up      bool
	epoch   int  // bumped on every crash/restart; stale scheduled events check it
	syncing bool // an fsync is in flight: input queues up, like a real host loop
	paused  bool // frozen (GC stall model): input queues up
	inbox   []func()
	tickDue bool // a tick arrived while busy (coalesced)
	rate    float64
	rnd     *rand.Rand // sync latency, restarts
	life    int

	// state machine
	applied uint64
	appHash uint64

	// KV mode: the service on top of the Raft core (nil in the Raft safety suite)
	kv  *kv.Store
	rs  *rsm.Server
	srv *kv.Server

	// durability requirements built from what this node released (see
	// checker.durability): they must survive any crash
	maxTermReleased uint64
	votes           map[uint64]uint64 // term -> candidate voted for (released)
	acks            map[uint64]uint64 // index -> term acknowledged to a leader

	// stats of earlier lives of this node
	carry raft.Status

	maxEntries int    // Raft.Config.MaxEntriesPerMsg for this run
	snapEvery  uint64 // compact when this many entries were applied since the last snapshot (0 = never)
}

func (n *node) busy() bool { return n.syncing || n.paused }

// event delivers external input (a message, a client request).
func (n *node) event(f func()) {
	if !n.up {
		return
	}
	if n.busy() {
		n.inbox = append(n.inbox, f)
		return
	}
	n.exec(f)
}

func (n *node) exec(f func()) {
	f()
	n.pump()
	if n.rs != nil {
		n.rs.Check() // requests of a deposed leader get NOT_LEADER
	}
	n.s.chk.afterEvent(n)
}

func (n *node) drain() {
	for n.up && !n.busy() && !n.s.stop && (len(n.inbox) > 0 || n.tickDue) {
		if n.tickDue {
			n.tickDue = false
			n.exec(n.r.Tick)
			continue
		}
		f := n.inbox[0]
		n.inbox = n.inbox[1:]
		n.exec(f)
	}
}

func (n *node) scheduleTick() {
	ep := n.epoch
	d := Time(float64(tickPeriod) / n.rate)
	n.s.after(d, func() {
		if !n.up || n.epoch != ep {
			return
		}
		n.scheduleTick()
		if n.busy() {
			n.tickDue = true
			return
		}
		n.exec(n.r.Tick)
	})
}

func (n *node) syncDelay() Time {
	d := 100_000 + Time(n.rnd.Int64N(int64(6*Millisecond)))
	if n.rnd.IntN(40) == 0 {
		d += Time(n.rnd.Int64N(int64(80 * Millisecond))) // a slow fsync
	}
	return d
}

// pump collects Ready batches. A batch that needed an fsync is held back for
// the fsync's virtual duration: the node stops processing input meanwhile
// (as the production host loop does) and only then releases messages and
// applies committed entries.
func (n *node) pump() {
	for n.up && !n.busy() {
		rd, ok := n.r.Ready()
		if !ok {
			return
		}
		n.s.mix("ready", n.id, uint64(len(rd.Messages)), uint64(len(rd.Committed)))
		if !rd.Synced {
			n.release(rd)
			continue
		}
		d, ep := n.syncDelay(), n.epoch
		if rd.Early { // mutant M5: reply before the data is safe
			n.release(rd)
			n.s.after(d, func() {
				if n.up && n.epoch == ep {
					n.store.Settle()
				}
			})
			continue
		}
		n.syncing = true
		n.s.after(d, func() {
			if !n.up || n.epoch != ep {
				return
			}
			n.store.Settle()
			n.syncing = false
			n.release(rd)
			n.s.chk.afterEvent(n)
			n.pump()
			n.drain()
		})
		return
	}
}

// release sends the messages of a batch, applies its snapshot and committed
// entries and tells Raft.
func (n *node) release(rd raft.Ready) {
	s := n.s
	for _, m := range rd.Messages {
		n.maxTermReleased = max(n.maxTermReleased, m.Term)
		switch m.Type {
		case pb.MsgType_VOTE_RESP:
			if m.VoteGranted {
				n.votes[m.Term] = m.To
			}
		case pb.MsgType_REQUEST_VOTE:
			n.votes[m.Term] = n.id
		case pb.MsgType_APPEND_RESP, pb.MsgType_INSTALL_SNAPSHOT_RESP:
			if m.Success && m.MatchIndex > n.r.Status().SnapIndex {
				if t, ok := n.r.TermAt(m.MatchIndex); ok {
					n.acks[m.MatchIndex] = t
				}
			}
		}
		s.net.send(n.id, m.To, m)
	}
	if rd.Snapshot != nil {
		n.restore(rd.Snapshot)
	}
	for _, e := range rd.Committed {
		n.apply(e)
	}
	n.r.Advance(rd)
	if n.rs != nil {
		if err := n.rs.MaybeCompact(); err != nil {
			s.violate("StateMachineSafety", "node %d: compaction failed: %v", n.id, err)
		}
	} else if n.snapEvery > 0 && n.applied >= n.r.Status().SnapIndex+n.snapEvery {
		if err := n.r.Compact(n.applied, n.snapshotBytes()); err != nil {
			s.violate("StateMachineSafety", "node %d: compaction failed: %v", n.id, err)
		}
	}
}

// ---- toy state machine -------------------------------------------------------

func entryDigest(e *pb.Entry) uint64 {
	h := fnv.New64a()
	var b [9]byte
	binary.LittleEndian.PutUint64(b[:8], e.Term)
	b[8] = byte(e.Type)
	h.Write(b[:])
	h.Write(e.Data)
	return h.Sum64()
}

func chain(h uint64, e *pb.Entry) uint64 {
	var b [24]byte
	binary.LittleEndian.PutUint64(b[0:8], h)
	binary.LittleEndian.PutUint64(b[8:16], e.Index)
	binary.LittleEndian.PutUint64(b[16:24], entryDigest(e))
	f := fnv.New64a()
	f.Write(b[:])
	return f.Sum64()
}

func (n *node) apply(e *pb.Entry) {
	s := n.s
	if e.Index != n.applied+1 {
		s.violate("StateMachineSafety", "node %d applied index %d after %d (not contiguous)", n.id, e.Index, n.applied)
		return
	}
	n.applied = e.Index
	n.appHash = chain(n.appHash, e)
	if n.rs != nil {
		// The state machine's reply goes into the hash too, so replicas that
		// execute the same entries differently are caught at once.
		if res := n.rs.ApplyEntry(e); e.Type == pb.EntryType_ENTRY_COMMAND {
			f := fnv.New64a()
			f.Write(res)
			n.appHash = mixHash(n.appHash, f.Sum64())
		}
	}
	s.chk.onApply(n, e)
	s.mix("apply", n.id, e.Index, n.appHash)
	if e.Type == pb.EntryType_ENTRY_COMMAND && n.rs == nil {
		s.wl.applied(n, e)
	}
}

// snapshotBytes: applied index, hash, and some padding so snapshots have size.
func (n *node) snapshotBytes() []byte {
	b := make([]byte, 16, 16+int(n.applied%64))
	binary.LittleEndian.PutUint64(b[0:8], n.applied)
	binary.LittleEndian.PutUint64(b[8:16], n.appHash)
	return append(b, make([]byte, n.applied%64)...)
}

func (n *node) restore(sr *raft.SnapshotRestore) {
	if len(sr.Data) < 16 || binary.LittleEndian.Uint64(sr.Data[0:8]) != sr.Index {
		n.s.violate("StateMachineSafety", "node %d: snapshot payload does not match its index %d", n.id, sr.Index)
		return
	}
	n.applied = sr.Index
	n.appHash = binary.LittleEndian.Uint64(sr.Data[8:16])
	if n.rs != nil {
		if err := n.rs.Restore(sr.Data); err != nil {
			n.s.violate("StateMachineSafety", "node %d: cannot restore the key-value store from the snapshot at %d: %v", n.id, sr.Index, err)
			return
		}
	}
	n.s.chk.onRestore(n, sr)
	n.s.mix("restore", n.id, sr.Index, n.appHash)
}

// ---- lifecycle -----------------------------------------------------------------

func (s *Sim) newRaft(n *node) *raft.Raft {
	peers := make([]uint64, len(s.nodes))
	for i := range peers {
		peers[i] = uint64(i + 1)
	}
	n.life++
	r, err := raft.New(raft.Config{
		ID: n.id, Peers: peers, ElectionTicks: [2]int{30, 60}, HeartbeatTicks: 5, MaxEntriesPerMsg: n.maxEntries,
		Rand:    s.stream(fmt.Sprintf("raft/%d/%d", n.id, n.life)),
		Storage: n.store,
	})
	if err != nil {
		panic(err)
	}
	return r
}

func (s *Sim) startNode(n *node) {
	n.r = s.newRaft(n)
	if s.kvMode {
		n.kv = kv.New()
		n.rs = rsm.New(n.r, kvSM{n}, s.snapBytes)
		n.srv = kv.NewServer(n.r, n.rs, n.kv)
	}
	n.up, n.syncing, n.paused, n.tickDue = true, false, false, false
	n.inbox = nil
	n.applied, n.appHash = 0, 0
	n.epoch++
	s.chk.onStart(n)
	n.scheduleTick()
	n.exec(func() {}) // first Ready: surfaces the recovered snapshot
}

// crash stops the node and keeps what its disk would have: the durable image
// plus a random prefix of what was in flight.
func (s *Sim) crashNode(n *node, power bool) {
	if !n.up {
		return
	}
	s.stats.Crashes++
	if power {
		s.stats.PowerLosses++
	}
	s.mix("crash", n.id, uint64(n.epoch), 0)
	st := n.r.Status()
	n.carry.Elections += st.Elections
	n.carry.Won += st.Won
	n.carry.SnapsSent += st.SnapsSent
	n.carry.SnapsInst += st.SnapsInst
	n.carry.Compactions += st.Compactions
	s.chk.beforeCrash(n)
	n.up = false
	n.epoch++
	n.inbox, n.syncing, n.paused = nil, false, false
	n.store = n.store.Crash(n.rnd)
	n.r, n.kv, n.rs, n.srv = nil, nil, nil, nil
}

func (s *Sim) restartNode(n *node) {
	if n.up {
		return
	}
	s.mix("restart", n.id, uint64(n.epoch), 0)
	st, _ := n.store.Load()
	s.chk.checkRecovered(n, st)
	n.rate = s.pickRate()
	s.startNode(n)
}

func (s *Sim) pickRate() float64 {
	if !s.prof.cfg().skew {
		return 1
	}
	return 0.9 + 0.2*s.flt.rnd.Float64()
}

func sortedKeys(m map[uint64]uint64) []uint64 {
	ks := make([]uint64, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	slices.Sort(ks)
	return ks
}

// kvSM adapts the node's KV store to rsm.StateMachine. The snapshot carries
// the toy header (applied index, state hash) in front of the store, so the
// checker's "all state machines agree" hash survives InstallSnapshot.
type kvSM struct{ n *node }

func (m kvSM) Apply(cmd []byte) []byte { return m.n.kv.Apply(cmd) }

func (m kvSM) Snapshot() []byte {
	b := make([]byte, 16)
	binary.LittleEndian.PutUint64(b[0:8], m.n.applied)
	binary.LittleEndian.PutUint64(b[8:16], m.n.appHash)
	return append(b, m.n.kv.Snapshot()...)
}

func (m kvSM) Restore(snapshot []byte) error { return m.n.kv.Restore(snapshot[16:]) }
