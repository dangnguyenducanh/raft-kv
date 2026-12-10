package sim

// The multi-group simulator (SPEC M5): one virtual clock, one seeded random
// source and one simulated network for a controller group (3 replicas) and
// three replica groups (3 replicas each). Every replica is a replica.Replica,
// the same type the production host runs. Faults hit any group; a reconfig
// driver issues Join / Leave / Move while the clients run; the clients are
// ShardClerks whose history Porcupine checks, as for the single group.
//
// What is checked here (the Raft rules are checked by the single-group
// simulator on the same raft package; here the replicas of a group must also
// end with equal state machines):
//
//   - ShardOwnership: a group only executes a request for a shard that the
//     configuration it is in assigns to it, and no shard is served by two
//     groups at the same configuration number (a global ledger of the
//     controller's configurations is the independent source of truth);
//   - ControllerAgreement: controller replicas never disagree on a configuration;
//   - Convergence: after the final heal every group reaches the controller's
//     last configuration, no shard is left half-moved, each shard is Serving in
//     exactly the group that owns it and Invalid elsewhere, and the replicas of
//     a group have equal state machines;
//   - Liveness: all clients finish;
//   - linearizability of the history, including a final read of every key
//     after everything has settled (so every acknowledged write must still be
//     there): done by Porcupine in the test.

import (
	"fmt"
	"math/rand/v2"
	"slices"

	"github.com/anishathalye/porcupine"
	"google.golang.org/protobuf/proto"

	kvclient "github.com/dangnguyenducanh/raft-kv/internal/client"
	"github.com/dangnguyenducanh/raft-kv/internal/linz"
	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/raft"
	"github.com/dangnguyenducanh/raft-kv/internal/replica"
	"github.com/dangnguyenducanh/raft-kv/internal/shardctrler"
	"github.com/dangnguyenducanh/raft-kv/internal/shardkv"
	"github.com/dangnguyenducanh/raft-kv/internal/storage/simstore"
	"github.com/dangnguyenducanh/raft-kv/internal/transport"
)

const ctrlGID uint32 = 100

// ShardProfiles are the fault profiles of the sharded runs.
var ShardProfiles = []Profile{Calm, Lossy, Partitions, Crashes, Chaos}

var shardGIDs = []uint32{1, 2, 3}

type sGroup struct {
	gid   uint32
	kind  replica.Kind
	ids   []uint64
	nodes []*sNode
	addrs []string
}

type sNode struct {
	w     *shardWorld
	g     *sGroup
	id    uint64
	addr  transport.Addr
	store *simstore.Store
	rep   *replica.Replica
	rnd   *rand.Rand

	up      bool
	epoch   int
	syncing bool
	inbox   []func()
	tickDue bool
	life    int
}

type shardWorld struct {
	*Sim
	groups  []*sGroup // [0] is the controller group
	byAddr  map[transport.Addr]*sNode
	blocked map[[2]transport.Addr]int
	frnd    *rand.Rand

	maxEntries int

	// ledger of what the controller decided and what the groups did
	cfgs      map[uint64]*pb.Config
	maxCfg    uint64
	served    map[[2]uint64]uint64
	installed map[[2]uint64]bool

	drv        *reconfigDriver
	final      bool
	finalReads int

	own     bool              // OwnKeys workload
	ownLast map[string]string // key -> last value acknowledged to its client
}

func (g *sGroup) leader() *sNode {
	var best *sNode
	for _, n := range g.nodes {
		if n.up && n.rep.R.Status().Role == raft.Leader {
			if best == nil || n.rep.R.Status().Term > best.rep.R.Status().Term {
				best = n
			}
		}
	}
	return best
}

func (w *shardWorld) group(gid uint32) *sGroup {
	for _, g := range w.groups {
		if g.gid == gid {
			return g
		}
	}
	return nil
}

// ---- network -------------------------------------------------------------------

type simTransport struct {
	w    *shardWorld
	from transport.Addr
}

func (t simTransport) Send(to transport.Addr, env *pb.Envelope) { t.w.send(t.from, to, env) }

func (w *shardWorld) send(from, to transport.Addr, env *pb.Envelope) {
	w.stats.Messages++
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(env)
	if err != nil {
		panic(err)
	}
	nt := w.net
	if w.blocked[[2]transport.Addr{from, to}] > 0 || (nt.drop > 0 && nt.rnd.Float64() < nt.drop) {
		w.stats.Drops++
		return
	}
	w.deliver(from, to, b)
	if nt.dup > 0 && nt.rnd.Float64() < nt.dup {
		w.stats.Dups++
		w.deliver(from, to, b)
	}
}

func (w *shardWorld) deliver(from, to transport.Addr, b []byte) {
	w.after(w.net.latency(), func() {
		dst := w.byAddr[to]
		if dst == nil || !dst.up || w.blocked[[2]transport.Addr{from, to}] > 0 {
			w.stats.Drops++
			return
		}
		env := &pb.Envelope{}
		if err := proto.Unmarshal(b, env); err != nil {
			panic(err)
		}
		w.mix("deliver", dst.id, uint64(dst.g.gid), uint64(len(b)))
		dst.event(func() { dst.rep.Recv(from, env) })
	})
}

func (w *shardWorld) cut(a, b *sNode, delta int) {
	w.blocked[[2]transport.Addr{a.addr, b.addr}] += delta
	w.blocked[[2]transport.Addr{b.addr, a.addr}] += delta
}

// ---- nodes ---------------------------------------------------------------------

func (n *sNode) event(f func()) {
	if !n.up {
		return
	}
	if n.syncing {
		n.inbox = append(n.inbox, f)
		return
	}
	n.exec(f)
}

func (n *sNode) exec(f func()) {
	f()
	n.pump()
	n.rep.Check()
	n.w.afterEvent(n)
}

func (n *sNode) drain() {
	for n.up && !n.syncing && !n.w.stop && (len(n.inbox) > 0 || n.tickDue) {
		if n.tickDue {
			n.tickDue = false
			n.exec(n.rep.Tick)
			continue
		}
		f := n.inbox[0]
		n.inbox = n.inbox[1:]
		n.exec(f)
	}
}

func (n *sNode) scheduleTick() {
	ep := n.epoch
	n.w.after(tickPeriod, func() {
		if !n.up || n.epoch != ep {
			return
		}
		n.scheduleTick()
		if n.syncing {
			n.tickDue = true
			return
		}
		n.exec(n.rep.Tick)
	})
}

func (n *sNode) syncDelay() Time {
	d := 100_000 + Time(n.rnd.Int64N(int64(6*Millisecond)))
	if n.rnd.IntN(40) == 0 {
		d += Time(n.rnd.Int64N(int64(80 * Millisecond)))
	}
	return d
}

// pump is node.pump of the single-group simulator on replica.Replica: a batch
// that needed an fsync is held back for the fsync's virtual duration, the node
// takes no input meanwhile, and only then are messages released and entries
// applied.
func (n *sNode) pump() {
	for n.up && !n.syncing {
		rd, ok := n.rep.Ready()
		if !ok {
			return
		}
		n.w.mix("ready", n.id, uint64(len(rd.Messages)), uint64(len(rd.Committed)))
		if !rd.Synced {
			n.release(rd)
			continue
		}
		d, ep := n.syncDelay(), n.epoch
		n.syncing = true
		n.w.after(d, func() {
			if !n.up || n.epoch != ep {
				return
			}
			n.store.Settle()
			n.syncing = false
			n.release(rd)
			n.rep.Check()
			n.w.afterEvent(n)
			n.pump()
			n.drain()
		})
		return
	}
}

func (n *sNode) release(rd raft.Ready) {
	if err := n.rep.Release(rd); err != nil {
		n.w.violate("StateMachineSafety", "%s: %v", n.addr, err)
	}
}

func (w *shardWorld) start(n *sNode) {
	n.life++
	var ctrl []transport.Addr
	for _, a := range w.groups[0].addrs {
		ctrl = append(ctrl, transport.Addr(a))
	}
	cfg := replica.Config{
		Kind: n.g.kind, Group: n.g.gid, ID: n.id, Peers: n.g.ids, Storage: n.store,
		Transport: simTransport{w, n.addr}, Rand: w.stream(fmt.Sprintf("raft/%s/%d", n.addr, n.life)),
		MaxEntriesPerMsg: w.maxEntries, SnapBytes: w.snapBytes, Ctrl: ctrl,
		OnShardSM: func(sm *shardkv.SM) {
			sm.OnExec = w.onExec
			sm.OnInstall = w.onInstall
		},
	}
	rep, err := replica.New(cfg)
	if err != nil {
		panic(err)
	}
	n.rep = rep
	n.up, n.syncing, n.tickDue = true, false, false
	n.inbox = nil
	n.epoch++
	n.scheduleTick()
	n.exec(func() {}) // first Ready: surfaces the recovered snapshot
}

func (w *shardWorld) crash(n *sNode) {
	if !n.up {
		return
	}
	w.stats.Crashes++
	w.mix("crash", n.id, uint64(n.g.gid), uint64(n.epoch))
	st := n.rep.R.Status()
	w.stats.Elections += st.Elections
	w.stats.SnapsInst += st.SnapsInst
	w.stats.Compactions += st.Compactions
	n.up = false
	n.epoch++
	n.inbox, n.syncing = nil, false
	n.store = n.store.Crash(n.rnd)
	n.rep = nil
}

func (w *shardWorld) restart(n *sNode) {
	if n.up {
		return
	}
	w.mix("restart", n.id, uint64(n.g.gid), uint64(n.epoch))
	w.start(n)
}

// ---- checkers ------------------------------------------------------------------

// afterEvent records the controller's decisions in the global ledger and checks
// that all controller replicas agree with it.
func (w *shardWorld) afterEvent(n *sNode) {
	if n.g.kind != replica.Ctrl || !n.up || w.stop {
		return
	}
	st := n.rep.CtrlSM
	latest := st.Latest().Num
	for num := w.maxCfg + 1; num <= latest; num++ {
		w.cfgs[num] = proto.Clone(st.Config(int64(num))).(*pb.Config)
		w.maxCfg = num
	}
	if latest > 0 && !proto.Equal(w.cfgs[latest], st.Config(int64(latest))) {
		w.violate("ControllerAgreement", "%s has a different configuration %d than another controller replica", n.addr, latest)
	}
}

func (w *shardWorld) onExec(cfgNum uint64, shard int, gid uint64) {
	w.mix("exec", gid, cfgNum, uint64(shard))
	c := w.cfgs[cfgNum]
	if c == nil || c.Shards[shard] != gid {
		owner := uint64(0)
		if c != nil {
			owner = c.Shards[shard]
		}
		w.violate("ShardOwnership", "group %d executed a request for shard %d at configuration %d, which gives it to group %d", gid, shard, cfgNum, owner)
		return
	}
	k := [2]uint64{cfgNum, uint64(shard)}
	if g, ok := w.served[k]; ok && g != gid {
		w.violate("DoubleServing", "shard %d served by groups %d and %d at configuration %d", shard, g, gid, cfgNum)
		return
	}
	w.served[k] = gid
}

func (w *shardWorld) onInstall(cfgNum uint64, shard int, gid uint64) {
	w.mix("install", gid, cfgNum, uint64(shard))
	if c := w.cfgs[cfgNum]; c == nil || c.Shards[shard] != gid {
		w.violate("ShardOwnership", "group %d installed shard %d at configuration %d, which does not give it the shard", gid, shard, cfgNum)
		return
	}
	w.installed[[2]uint64{cfgNum, uint64(shard)}] = true
}

// converged: every replica of every shard group is up, in the controller's last
// configuration and has no migration in progress.
func (w *shardWorld) converged() bool {
	for _, g := range w.groups {
		for _, n := range g.nodes {
			if !n.up {
				return false
			}
			if g.kind == replica.ShardKV {
				sm := n.rep.ShardSM
				if sm.Config().Num != w.maxCfg || !sm.Stable() {
					return false
				}
			}
		}
	}
	return true
}

func (w *shardWorld) finalChecks() {
	last := w.cfgs[w.maxCfg]
	for _, g := range w.groups {
		var applied, digest uint64
		for i, n := range g.nodes {
			st := n.rep.R.Status()
			d := n.rep.Digest()
			if i == 0 {
				applied, digest = st.Applied, d
			} else if st.Applied != applied {
				w.violate("Liveness", "group %d: %s applied %d entries, %s applied %d, 3 s after convergence", g.gid, n.addr, st.Applied, g.nodes[0].addr, applied)
				return
			} else if d != digest {
				w.violate("StateMachineSafety", "group %d: state machines of %s and %s differ although both applied %d entries", g.gid, n.addr, g.nodes[0].addr, applied)
				return
			}
			if g.kind != replica.ShardKV {
				continue
			}
			for s := 0; s < shardctrler.NShards; s++ {
				want := shardkv.Invalid
				if last.Shards[s] == uint64(g.gid) {
					want = shardkv.Serving
				}
				if got := n.rep.ShardSM.State(s); got != want {
					w.violate("Convergence", "%s: shard %d is %s, expected %s at final configuration %d (owner group %d)", n.addr, s, got, want, w.maxCfg, last.Shards[s])
					return
				}
			}
		}
	}
}

// ---- faults --------------------------------------------------------------------

func (w *shardWorld) pickGroup() *sGroup { return w.groups[w.frnd.IntN(len(w.groups))] }

func (w *shardWorld) pickNode() *sNode {
	g := w.pickGroup()
	return g.nodes[w.frnd.IntN(len(g.nodes))]
}

func (w *shardWorld) healAfter(min, spread Time, undo func()) {
	w.after(min+Time(w.frnd.Int64N(int64(spread))), func() {
		if !w.healed {
			undo()
		}
	})
}

func (w *shardWorld) crashFor(n *sNode) {
	if w.healed || !n.up {
		return
	}
	w.crash(n)
	w.after(200*Millisecond+Time(w.frnd.Int64N(int64(4*Second))), func() {
		if !w.healed {
			w.restart(n)
		}
	})
}

func (w *shardWorld) cutAll(pairs [][2]*sNode, delta int) {
	for _, p := range pairs {
		w.cut(p[0], p[1], delta)
	}
}

func (w *shardWorld) faultKinds() []func() {
	cfg := w.prof.cfg()
	var kinds []func()
	if cfg.partitions {
		kinds = append(kinds,
			func() { // split one group in two
				g := w.pickGroup()
				perm := w.frnd.Perm(len(g.nodes))
				k := 1 + w.frnd.IntN(len(g.nodes)-1)
				in := map[int]bool{}
				for _, i := range perm[:k] {
					in[i] = true
				}
				var pairs [][2]*sNode
				for i, a := range g.nodes {
					for j, b := range g.nodes {
						if in[i] && !in[j] {
							pairs = append(pairs, [2]*sNode{a, b})
						}
					}
				}
				w.stats.Partitions++
				w.cutAll(pairs, 1)
				w.healAfter(Second, 5*Second, func() { w.cutAll(pairs, -1) })
			},
			func() { // isolate a leader from the whole world
				l := w.pickGroup().leader()
				if l == nil {
					return
				}
				var pairs [][2]*sNode
				for _, g := range w.groups {
					for _, n := range g.nodes {
						if n != l {
							pairs = append(pairs, [2]*sNode{l, n})
						}
					}
				}
				w.stats.Partitions++
				w.cutAll(pairs, 1)
				w.healAfter(Second, 4*Second, func() { w.cutAll(pairs, -1) })
			},
			func() { // cut two groups from each other: migration traffic stops, each group stays healthy inside
				a, b := w.pickGroup(), w.pickGroup()
				if a == b {
					return
				}
				var pairs [][2]*sNode
				for _, x := range a.nodes {
					for _, y := range b.nodes {
						pairs = append(pairs, [2]*sNode{x, y})
					}
				}
				w.stats.Partitions++
				w.cutAll(pairs, 1)
				w.healAfter(Second, 5*Second, func() { w.cutAll(pairs, -1) })
			})
	}
	if cfg.crashes {
		kinds = append(kinds,
			func() { w.crashFor(w.pickNode()) },
			func() { // crash a leader a few ms after it started replicating
				l := w.pickGroup().leader()
				if l == nil {
					return
				}
				w.after(Time(w.frnd.Int64N(int64(30*Millisecond))), func() { w.crashFor(l) })
			},
			func() { // power loss for one whole group
				w.stats.PowerLosses++
				for _, n := range w.pickGroup().nodes {
					w.crashFor(n)
				}
			})
	}
	return kinds
}

func (w *shardWorld) startFaults() {
	cfg := w.prof.cfg()
	if cfg.lossy {
		w.net.drop = 0.03 + 0.17*w.frnd.Float64()
		w.net.dup = 0.10 * w.frnd.Float64()
		w.net.spikes = true
	}
	kinds := w.faultKinds()
	if len(kinds) == 0 {
		return
	}
	var tick func()
	tick = func() {
		if w.now >= w.faultEnd || w.stop {
			return
		}
		kinds[w.frnd.IntN(len(kinds))]()
		w.after(300*Millisecond+Time(w.frnd.Int64N(int64(1700*Millisecond))), tick)
	}
	w.at(w.faultStart, tick)
}

func (w *shardWorld) heal() {
	w.healed = true
	w.mix("heal", 0, 0, 0)
	w.net.drop, w.net.dup, w.net.spikes = 0, 0, false
	clear(w.blocked)
	for _, g := range w.groups {
		for _, n := range g.nodes {
			if !n.up {
				w.restart(n)
			}
		}
	}
}

// ---- client side ---------------------------------------------------------------

// clientSend sends req to the replica at addr over the client link and routes
// the answer to onResp.
func (w *shardWorld) clientSend(l *kvLoad, to transport.Addr, req *pb.Request, onResp func(seq uint64, resp *pb.Response)) {
	l.link(func() {
		n := w.byAddr[to]
		if n == nil {
			return
		}
		n.event(func() {
			n.rep.HandleClient(req, func(resp *pb.Response) {
				l.link(func() { onResp(req.Seq, resp) })
			})
		})
	})
}

// shardEnv connects a ShardClerk to the simulated world.
type shardEnv struct {
	w  *shardWorld
	l  *kvLoad
	ck func() *kvclient.ShardClerk
}

func (e *shardEnv) After(d int64, f func()) { e.w.after(d, f) }
func (e *shardEnv) Send(to string, req *pb.Request) {
	e.w.clientSend(e.l, transport.Addr(to), req, e.ck().OnResponse)
}

// ctrlEnv connects a plain Clerk to the controller group (server index = replica id - 1).
type ctrlEnv struct {
	w  *shardWorld
	l  *kvLoad
	ck func() *kvclient.Clerk
}

func (e *ctrlEnv) After(d int64, f func()) { e.w.after(d, f) }
func (e *ctrlEnv) Send(server int, req *pb.Request) {
	e.w.clientSend(e.l, transport.Addr(e.w.groups[0].addrs[server]), req, e.ck().OnResponse)
}

// startOwnWorkload: every client writes its own key, value = running counter.
func (w *shardWorld) startOwnWorkload() {
	l := &kvLoad{s: w.Sim, rnd: w.stream("workload"), cnet: w.stream("clientnet")}
	w.kl = l
	nc := 5 + l.rnd.IntN(4)
	w.wl = &workload{s: w.Sim, done: map[uint64]Time{}, nclients: nc}
	ctrl := slices.Clone(w.groups[0].addrs)
	for i := 0; i < nc; i++ {
		key := fmt.Sprintf("own%d", i)
		l.keys = append(l.keys, key)
		rnd := w.stream(fmt.Sprintf("own/%d", i))
		total := 60 + l.rnd.IntN(40)
		var ck *kvclient.ShardClerk
		ck = kvclient.NewShardClerk(1000+uint64(i), ctrl, &shardEnv{w: w, l: l, ck: func() *kvclient.ShardClerk { return ck }}, rnd)
		var next func(n int)
		next = func(n int) {
			if n > total {
				w.wl.finished++
				if w.wl.finished == nc {
					w.wl.allDone = w.now
				}
				return
			}
			v := fmt.Sprint(n)
			ck.Do(&pb.Request{Op: pb.OpType_OP_PUT, Key: key, Value: v}, func(*pb.Response, int) {
				w.ownLast[key] = v // acknowledged
				w.stats.KVOps++
				w.after(Time(rnd.Int64N(int64(400*Millisecond))), func() { next(n + 1) })
			})
		}
		w.at(2*Second+Time(rnd.Int64N(int64(500*Millisecond))), func() { next(1) })
	}
}

func (w *shardWorld) startWorkload() {
	if w.own {
		w.startOwnWorkload()
		return
	}
	l := &kvLoad{s: w.Sim, rnd: w.stream("workload"), cnet: w.stream("clientnet")}
	w.kl = l
	nk := 6 + l.rnd.IntN(5)
	for i := 0; i < nk; i++ {
		l.keys = append(l.keys, fmt.Sprintf("k%d", i))
	}
	nc := 5 + l.rnd.IntN(4)
	w.wl = &workload{s: w.Sim, done: map[uint64]Time{}, nclients: nc}
	ctrl := slices.Clone(w.groups[0].addrs)
	for i := 0; i < nc; i++ {
		c := &kvClient{l: l, id: uint64(i + 1), rnd: w.stream(fmt.Sprintf("kvclient/%d", i+1)),
			total: 50 + l.rnd.IntN(40), seen: map[string]string{}}
		var ck *kvclient.ShardClerk
		ck = kvclient.NewShardClerk(1000+c.id, ctrl, &shardEnv{w: w, l: l, ck: func() *kvclient.ShardClerk { return ck }}, c.rnd)
		c.ck = ck
		l.clients = append(l.clients, c)
		w.at(2*Second+Time(c.rnd.Int64N(int64(500*Millisecond))), c.next)
	}
}

// reconfigDriver issues Join / Leave / Move through a Clerk of the controller
// group, one at a time, while the clients run. Group 1 joins first (all shards
// assigned, nothing to move), group 2 right after (8 shards move under
// traffic); then random operations that always leave at least one group.
type reconfigDriver struct {
	w       *shardWorld
	ck      *kvclient.Clerk
	rnd     *rand.Rand
	present []uint32
	step    int
	done    bool
}

func (w *shardWorld) groupServers(gid uint32) *pb.GroupServers {
	return &pb.GroupServers{Gid: uint64(gid), Servers: slices.Clone(w.group(gid).addrs)}
}

func (w *shardWorld) startReconfig() {
	d := &reconfigDriver{w: w, rnd: w.stream("reconfig")}
	w.drv = d
	var ck *kvclient.Clerk
	ck = kvclient.New(2000, 3, &ctrlEnv{w: w, l: w.kl, ck: func() *kvclient.Clerk { return ck }}, d.rnd)
	d.ck = ck
	w.at(2*Second, d.next)
}

func (d *reconfigDriver) next() {
	w := d.w
	if w.now >= w.faultEnd-3*Second {
		d.done = true
		return
	}
	var absent []uint32
	for _, g := range shardGIDs {
		if !slices.Contains(d.present, g) {
			absent = append(absent, g)
		}
	}
	req := &pb.Request{}
	var after func()
	switch r := d.rnd.IntN(10); {
	case d.step == 0:
		req.Op, req.Join = pb.OpType_OP_JOIN, []*pb.GroupServers{w.groupServers(1)}
		after = func() { d.present = append(d.present, 1) }
	case d.step == 1:
		req.Op, req.Join = pb.OpType_OP_JOIN, []*pb.GroupServers{w.groupServers(2)}
		after = func() { d.present = append(d.present, 2) }
	case r < 4 && len(absent) > 0:
		g := absent[d.rnd.IntN(len(absent))]
		req.Op, req.Join = pb.OpType_OP_JOIN, []*pb.GroupServers{w.groupServers(g)}
		after = func() { d.present = append(d.present, g) }
	case r < 7 && len(d.present) >= 2:
		g := d.present[d.rnd.IntN(len(d.present))]
		req.Op, req.Leave = pb.OpType_OP_LEAVE, []uint64{uint64(g)}
		after = func() { d.present = slices.DeleteFunc(d.present, func(x uint32) bool { return x == g }) }
	default:
		req.Op, req.Shard, req.Gid = pb.OpType_OP_MOVE, uint32(d.rnd.IntN(shardctrler.NShards)), uint64(d.present[d.rnd.IntN(len(d.present))])
		after = func() {}
	}
	d.step++
	d.ck.Do(req, func(*pb.Response, int) {
		after()
		w.stats.Reconfigs++
		w.after(Second+Time(d.rnd.Int64N(int64(2*Second))), d.next)
	})
}

// startFinalReads reads every key once, after everything has settled, with a
// fresh clerk. The reads go into the history like any other operation, so
// Porcupine fails the run if an acknowledged write is gone.
func (w *shardWorld) startFinalReads() {
	l := w.kl
	w.final = true
	ctrl := slices.Clone(w.groups[0].addrs)
	rnd := w.stream("final")
	var ck *kvclient.ShardClerk
	ck = kvclient.NewShardClerk(3000, ctrl, &shardEnv{w: w, l: l, ck: func() *kvclient.ShardClerk { return ck }}, rnd)
	client := len(l.clients)
	var read func(i int)
	read = func(i int) {
		if i == len(l.keys) {
			w.finalReads = i
			return
		}
		key := l.keys[i]
		call := w.now
		ck.Do(&pb.Request{Op: pb.OpType_OP_GET, Key: key}, func(resp *pb.Response, attempts int) {
			if want, ok := w.ownLast[key]; w.own && ok && (!resp.Found || resp.Value != want) {
				w.violate("LostWrite", "key %s reads %q (found=%v) after everything settled, but the last acknowledged Put wrote %q", key, resp.Value, resp.Found, want)
			}
			if w.own {
				w.stats.KVOps++
				read(i + 1)
				return
			}
			l.history = append(l.history, porcupine.Operation{ClientId: client, Input: linz.Input{Kind: linz.Get, Key: key}, Call: call,
				Output: linz.Output{Value: resp.Value, Found: resp.Found}, Return: w.now})
			w.stats.KVOps++
			read(i + 1)
		})
	}
	read(0)
}

// ---- run -----------------------------------------------------------------------

func runSharded(p Params) Result {
	s := &Sim{seed: p.Seed, prof: p.Profile, hash: 14695981039346656037, snapBytes: p.SnapBytes, kvMode: true}
	s.faultStart, s.faultEnd = 2*Second, 32*Second
	s.net = newNet(s, 0)
	w := &shardWorld{Sim: s, byAddr: map[transport.Addr]*sNode{}, blocked: map[[2]transport.Addr]int{},
		frnd: s.stream("faults"), cfgs: map[uint64]*pb.Config{0: shardctrler.NewConfig0()},
		served: map[[2]uint64]uint64{}, installed: map[[2]uint64]bool{}, own: p.OwnKeys, ownLast: map[string]string{}}
	params := s.stream("params")
	w.maxEntries = []int{2, 5, 256, 256}[params.IntN(4)]

	gids := append([]uint32{ctrlGID}, shardGIDs...)
	for i, gid := range gids {
		g := &sGroup{gid: gid, kind: replica.ShardKV}
		if i == 0 {
			g.kind = replica.Ctrl
		}
		for id := uint64(1); id <= 3; id++ {
			g.ids = append(g.ids, id)
			g.addrs = append(g.addrs, string(transport.AddrOf(gid, id)))
		}
		for _, id := range g.ids {
			n := &sNode{w: w, g: g, id: id, addr: transport.AddrOf(gid, id), store: simstore.New(),
				rnd: s.stream(fmt.Sprintf("node/%d/%d", gid, id))}
			g.nodes = append(g.nodes, n)
			w.byAddr[n.addr] = n
		}
		w.groups = append(w.groups, g)
	}
	w.startFaults()
	for _, g := range w.groups {
		for _, n := range g.nodes {
			w.start(n)
		}
	}
	w.startWorkload()
	w.startReconfig()

	w.at(w.faultEnd, func() {
		w.heal()
		healAt := w.now
		var settledAt Time
		var poll func()
		poll = func() {
			if w.stop {
				return
			}
			wl := w.wl
			switch {
			case w.final && w.finalReads == len(w.kl.keys):
				if settledAt == 0 {
					settledAt = w.now
				}
				if w.now >= settledAt+3*Second {
					w.finalChecks()
					w.stop = true
					return
				}
			case !w.final && wl.allDone != 0 && w.drv.done && w.converged():
				// clients finished, the driver stopped, every group reached the last
				// configuration: let the replicas catch up, then read everything back
				if settledAt == 0 {
					settledAt = w.now
				}
				if w.now >= settledAt+3*Second {
					settledAt = 0
					w.startFinalReads()
				}
			default:
				settledAt = 0
			}
			if w.now >= healAt+90*Second {
				w.violate("Liveness", "90 s after the final heal: %d of %d clients finished, driver done %v, converged %v, final reads %d of %d",
					wl.finished, wl.nclients, w.drv.done, w.converged(), w.finalReads, len(w.kl.keys))
				return
			}
			w.after(500*Millisecond, poll)
		}
		poll()
	})
	s.run(s.faultEnd + 150*Second)

	res := Result{Params: p, Nodes: 12, Failure: s.fail, TraceHash: s.hash, VirtualMs: s.now / Millisecond}
	for _, g := range w.groups {
		for _, n := range g.nodes {
			if n.up {
				st := n.rep.R.Status()
				s.stats.Elections += st.Elections
				s.stats.SnapsInst += st.SnapsInst
				s.stats.Compactions += st.Compactions
			}
		}
	}
	s.stats.Migrations = len(w.installed)
	s.stats.Configs = int(w.maxCfg)
	res.History, res.Keys = w.kl.history, len(w.kl.keys)
	res.Stats = s.stats
	if s.fail != nil {
		res.Trace = s.TraceTail()
	}
	return res
}
