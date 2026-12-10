// chaos runs the real thing under faults: kvserver processes on localhost with
// real disks and real gRPC, a nemesis that kills processes with SIGKILL and
// cuts links through the Admin service, client goroutines that record a
// history, and Porcupine on that history.
//
//	chaos --bin bin/kvserver --runs 30 --duration 60s                 5-replica KV group
//	chaos --bin bin/kvserver --runs 10 --duration 60s --sharded       controller 3 + 2 groups x 3, Join/Leave/Move under traffic
//
// scripts/run_chaos.sh builds the binaries and pins the servers to cores 0-1
// and this process to core 2.
package main

import (
	"context"
	"encoding/csv"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/anishathalye/porcupine"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/dangnguyenducanh/raft-kv/internal/host"
	"github.com/dangnguyenducanh/raft-kv/internal/linz"
	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/transport"
)

type node struct {
	addr  transport.Addr
	group uint32
	kind  string
	id    uint64
	hp    string
	dir   string
	cmd   *exec.Cmd
	admin pb.AdminClient
	conn  *grpc.ClientConn
}

func (n *node) up() bool { return n.cmd != nil }

type runCfg struct {
	bin, work, logs, cores string
	duration               time.Duration
	sharded                bool
	seed                   uint64
	snapBytes              int
}

type world struct {
	cfg         runCfg
	rnd         *rand.Rand
	dir         string
	nodes       []*node
	book        map[transport.Addr]string
	bookF       string
	ctrl        []string
	mu          sync.Mutex // guards history and the counters
	hist        []porcupine.Operation
	t0          time.Time
	kills       int
	leaderKills int
	links       int
	retried     int
	reconfigs   int
}

func freePorts(n int) []string {
	var ls []net.Listener
	var out []string
	for i := 0; i < n; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			log.Fatal(err)
		}
		ls = append(ls, l)
		out = append(out, l.Addr().String())
	}
	for _, l := range ls {
		l.Close()
	}
	return out
}

func newWorld(cfg runCfg, dir string) *world {
	w := &world{cfg: cfg, dir: dir, rnd: rand.New(rand.NewPCG(cfg.seed, 7)), book: map[transport.Addr]string{}}
	type g struct {
		gid  uint32
		kind string
		n    int
	}
	groups := []g{{1, "kv", 5}}
	if cfg.sharded {
		groups = []g{{100, "ctrl", 3}, {1, "shardkv", 3}, {2, "shardkv", 3}}
	}
	total := 0
	for _, x := range groups {
		total += x.n
	}
	ports := freePorts(total)
	var lines []string
	for _, x := range groups {
		for id := uint64(1); id <= uint64(x.n); id++ {
			a := transport.AddrOf(x.gid, id)
			hp := ports[0]
			ports = ports[1:]
			n := &node{addr: a, group: x.gid, kind: x.kind, id: id, hp: hp, dir: filepath.Join(dir, "data", strings.ReplaceAll(string(a), "/", "_"))}
			w.nodes = append(w.nodes, n)
			w.book[a] = hp
			lines = append(lines, fmt.Sprintf("%s=%s", a, hp))
			if x.kind == "ctrl" {
				w.ctrl = append(w.ctrl, string(a))
			}
		}
	}
	w.bookF = filepath.Join(dir, "book.txt")
	must(os.MkdirAll(dir, 0o755))
	must(os.WriteFile(w.bookF, []byte(strings.Join(lines, "\n")+"\n"), 0o644))
	for _, n := range w.nodes {
		conn, err := grpc.NewClient(n.hp, grpc.WithTransportCredentials(insecure.NewCredentials()))
		must(err)
		n.conn, n.admin = conn, pb.NewAdminClient(conn)
	}
	return w
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func (w *world) start(n *node) {
	args := []string{"-c", w.cfg.cores, w.cfg.bin, "--kind", n.kind, "--group", fmt.Sprint(n.group), "--id", fmt.Sprint(n.id),
		"--book", w.bookF, "--data", n.dir, "--admin", "--snap-bytes", fmt.Sprint(w.cfg.snapBytes)}
	if len(w.ctrl) > 0 && n.kind == "shardkv" {
		args = append(args, "--ctrl", strings.Join(w.ctrl, ","))
	}
	cmd := exec.Command("taskset", args...)
	lf, err := os.OpenFile(filepath.Join(w.dir, strings.ReplaceAll(string(n.addr), "/", "_")+".log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	must(err)
	cmd.Stdout, cmd.Stderr = lf, lf
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	must(cmd.Start())
	go func() { cmd.Wait(); lf.Close() }()
	n.cmd = cmd
}

func (w *world) kill(n *node) {
	if n.cmd == nil {
		return
	}
	_ = syscall.Kill(-n.cmd.Process.Pid, syscall.SIGKILL) // kill -9: no chance to flush anything
	n.cmd = nil
	w.mu.Lock()
	w.kills++
	w.mu.Unlock()
}

func (w *world) killAll() {
	for _, n := range w.nodes {
		if n.cmd != nil {
			_ = syscall.Kill(-n.cmd.Process.Pid, syscall.SIGKILL)
			n.cmd = nil
		}
	}
}

func (w *world) status(n *node) *pb.StatusResp {
	if !n.up() {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
	defer cancel()
	st, err := n.admin.Status(ctx, &pb.StatusReq{})
	if err != nil {
		return nil
	}
	return st
}

func (w *world) leaderOf(group uint32) *node {
	var best *node
	var bt uint64
	for _, n := range w.nodes {
		if n.group != group {
			continue
		}
		if st := w.status(n); st != nil && st.Role == "leader" && (best == nil || st.Term > bt) {
			best, bt = n, st.Term
		}
	}
	return best
}

func (w *world) groupNodes(group uint32) []*node {
	var out []*node
	for _, n := range w.nodes {
		if n.group == group {
			out = append(out, n)
		}
	}
	return out
}

func (w *world) block(a, b *node, out, in bool) {
	if !a.up() {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, _ = a.admin.Block(ctx, &pb.BlockReq{Peer: string(b.addr), Out: out, In: in})
}

func (w *world) healLinks() {
	for _, n := range w.nodes {
		if n.up() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			_, _ = n.admin.Heal(ctx, &pb.Ack{})
			cancel()
		}
	}
}

// ---- nemesis ----------------------------------------------------------------------

func (w *world) groupIDs() []uint32 {
	var out []uint32
	for _, n := range w.nodes {
		if !slices.Contains(out, n.group) {
			out = append(out, n.group)
		}
	}
	return out
}

func (w *world) sleep(min, spread time.Duration, stop <-chan struct{}) bool {
	d := min + time.Duration(w.rnd.Int64N(int64(spread)+1))
	select {
	case <-time.After(d):
		return true
	case <-stop:
		return false
	}
}

// nemesis injects one fault at a time, holds it, repairs it, rests. Every fault
// is one of: kill -9 a random replica, kill -9 the leader, kill -9 a whole group
// (restart from disk), isolate a leader, split a group, cut one direction of a
// link, slow a replica down.
func (w *world) nemesis(stop <-chan struct{}) {
	for {
		if !w.sleep(500*time.Millisecond, 1500*time.Millisecond, stop) {
			return
		}
		groups := w.groupIDs()
		g := groups[w.rnd.IntN(len(groups))]
		nodes := w.groupNodes(g)
		var undo func()
		switch w.rnd.IntN(7) {
		case 0, 1: // kill a random replica
			n := nodes[w.rnd.IntN(len(nodes))]
			w.kill(n)
			undo = func() { w.start(n) }
		case 2: // kill the leader
			l := w.leaderOf(g)
			if l == nil {
				continue
			}
			w.kill(l)
			w.mu.Lock()
			w.leaderKills++
			w.mu.Unlock()
			undo = func() { w.start(l) }
		case 3: // kill the whole group, then restart it from disk
			for _, n := range nodes {
				w.kill(n)
			}
			undo = func() {
				for _, n := range nodes {
					w.start(n)
				}
			}
		case 4: // isolate the leader
			l := w.leaderOf(g)
			if l == nil {
				continue
			}
			for _, o := range nodes {
				if o != l {
					w.block(l, o, true, true)
					w.block(o, l, true, true)
				}
			}
			w.countLink()
			undo = w.healLinks
		case 5: // split the group in two
			perm := w.rnd.Perm(len(nodes))
			k := 1 + w.rnd.IntN(len(nodes)-1)
			for _, i := range perm[:k] {
				for _, j := range perm[k:] {
					w.block(nodes[i], nodes[j], true, true)
					w.block(nodes[j], nodes[i], true, true)
				}
			}
			w.countLink()
			undo = w.healLinks
		default: // one-way cut
			a, b := nodes[w.rnd.IntN(len(nodes))], nodes[w.rnd.IntN(len(nodes))]
			if a == b {
				continue
			}
			w.block(a, b, true, false)
			w.countLink()
			undo = w.healLinks
		}
		held := w.sleep(time.Second, 3*time.Second, stop)
		undo()
		if !held {
			return
		}
	}
}

func (w *world) countLink() {
	w.mu.Lock()
	w.links++
	w.mu.Unlock()
}

// repairAll restarts every dead replica and heals every link.
func (w *world) repairAll() {
	w.healLinks()
	for _, n := range w.nodes {
		if !n.up() {
			w.start(n)
		}
	}
}

// ---- clients ----------------------------------------------------------------------

type clerk interface {
	Do(context.Context, *pb.Request) (*pb.Response, int, error)
}

func (w *world) record(op porcupine.Operation, attempts int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.hist = append(w.hist, op)
	if attempts > 1 {
		w.retried++
	}
}

// client issues Get/Put/Append/CAS on a few keys until stop is closed (then it
// finishes the request in flight). A request is retried until it succeeds, so
// the history has no pending operations; a request that cannot finish before
// deadline makes the run fail (liveness).
func (w *world) client(id int, ck clerk, keys []string, stop <-chan struct{}, deadline context.Context, errs chan<- error) {
	rnd := rand.New(rand.NewPCG(w.cfg.seed, uint64(100+id)))
	seen := map[string]string{}
	for n := 1; ; n++ {
		select {
		case <-stop:
			return
		default:
		}
		key := keys[rnd.IntN(len(keys))]
		req := &pb.Request{Key: key}
		in := linz.Input{Key: key}
		tag := fmt.Sprintf("%d.%d", id, n)
		switch r := rnd.IntN(100); {
		case r < 35:
			in.Kind, req.Op = linz.Get, pb.OpType_OP_GET
		case r < 60:
			in.Kind, req.Op, in.Value = linz.Put, pb.OpType_OP_PUT, "p"+tag
		case r < 85:
			in.Kind, req.Op, in.Value = linz.Append, pb.OpType_OP_APPEND, "a"+tag+";"
		default:
			in.Kind, req.Op = linz.CAS, pb.OpType_OP_CAS
			in.Value, in.Create, in.Expect = "c"+tag, rnd.IntN(2) == 0, seen[key]
			if rnd.IntN(4) == 0 {
				in.Expect = "nothing"
			}
		}
		req.Value, req.Expect, req.Create = in.Value, in.Expect, in.Create
		call := time.Since(w.t0)
		resp, attempts, err := ck.Do(deadline, req)
		if err != nil {
			errs <- fmt.Errorf("client %d: %s %s did not complete: %w", id, in.Kind, key, err)
			return
		}
		out := linz.Output{Value: resp.Value, Found: resp.Found}
		switch resp.Err {
		case pb.Err_NO_KEY:
			out.Result = linz.NoKey
		case pb.Err_CAS_FAILED:
			out.Result = linz.CASFailed
		}
		w.record(porcupine.Operation{ClientId: id, Input: in, Call: int64(call), Output: out, Return: int64(time.Since(w.t0))}, attempts)
		switch in.Kind {
		case linz.Get:
			if out.Found {
				seen[key] = out.Value
			}
		case linz.Put:
			seen[key] = in.Value
		case linz.CAS:
			if out.Result == linz.OK {
				seen[key] = in.Value
			}
		}
		time.Sleep(150*time.Millisecond + time.Duration(rnd.Int64N(int64(250*time.Millisecond))))
	}
}

// reconfig issues Join/Leave/Move through the controller while the clients run.
func (w *world) reconfig(ck clerk, stop <-chan struct{}, deadline context.Context, errs chan<- error) {
	rnd := rand.New(rand.NewPCG(w.cfg.seed, 99))
	present := []uint32{}
	groups := []uint32{1, 2}
	do := func(req *pb.Request) bool {
		if _, _, err := ck.Do(deadline, req); err != nil {
			errs <- fmt.Errorf("controller request did not complete: %w", err)
			return false
		}
		w.mu.Lock()
		w.reconfigs++
		w.mu.Unlock()
		return true
	}
	servers := func(g uint32) *pb.GroupServers {
		names, _ := host.GroupServers(w.book, g)
		return &pb.GroupServers{Gid: uint64(g), Servers: names}
	}
	for step := 0; ; step++ {
		select {
		case <-stop:
			return
		case <-time.After(time.Duration(1000+rnd.IntN(3000)) * time.Millisecond):
		}
		var absent []uint32
		for _, g := range groups {
			if !slices.Contains(present, g) {
				absent = append(absent, g)
			}
		}
		req := &pb.Request{}
		var after func()
		switch r := rnd.IntN(10); {
		case step == 0:
			req.Op, req.Join, after = pb.OpType_OP_JOIN, []*pb.GroupServers{servers(1)}, func() { present = append(present, 1) }
		case step == 1:
			req.Op, req.Join, after = pb.OpType_OP_JOIN, []*pb.GroupServers{servers(2)}, func() { present = append(present, 2) }
		case r < 4 && len(absent) > 0:
			g := absent[0]
			req.Op, req.Join, after = pb.OpType_OP_JOIN, []*pb.GroupServers{servers(g)}, func() { present = append(present, g) }
		case r < 7 && len(present) >= 2:
			g := present[rnd.IntN(len(present))]
			req.Op, req.Leave, after = pb.OpType_OP_LEAVE, []uint64{uint64(g)}, func() { present = slices.DeleteFunc(present, func(x uint32) bool { return x == g }) }
		default:
			req.Op, req.Shard, req.Gid, after = pb.OpType_OP_MOVE, uint32(rnd.IntN(16)), uint64(present[rnd.IntN(len(present))]), func() {}
		}
		if !do(req) {
			return
		}
		after()
	}
}

// ---- one run ------------------------------------------------------------------------

type row struct {
	kind                                                     string
	run                                                      int
	seed                                                     uint64
	nodes                                                    int
	durS                                                     float64
	ops, keys, retried, kills, leaderKills, links, reconfigs int
	configs, installs                                        int
	result                                                   string
	checkMs                                                  float64
	load                                                     string
	note                                                     string
}

func loadavg() string {
	b, _ := os.ReadFile("/proc/loadavg")
	f := strings.Fields(string(b))
	if len(f) >= 3 {
		return strings.Join(f[:3], " ")
	}
	return ""
}

func (w *world) runOne(runIdx int) (r row) {
	cfg := w.cfg
	r = row{kind: "real", run: runIdx, seed: cfg.seed, nodes: len(w.nodes), load: loadavg()}
	if cfg.sharded {
		r.kind = "sharded-real"
	}
	fail := func(class, format string, a ...any) row {
		r.result, r.note = class, fmt.Sprintf(format, a...)
		return r
	}
	defer w.killAll()
	for _, n := range w.nodes {
		w.start(n)
	}
	// wait for a leader in every group
	deadline := time.Now().Add(20 * time.Second)
	for _, g := range w.groupIDs() {
		for w.leaderOf(g) == nil {
			if time.Now().After(deadline) {
				return fail("StartupFailed", "no leader in group %d after 20 s", g)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}

	pool := host.NewPool()
	defer pool.Close()
	var keys []string
	for i := 0; i < 8; i++ {
		keys = append(keys, fmt.Sprintf("k%d", i))
	}
	r.keys = len(keys)
	mk := func() clerk {
		if cfg.sharded {
			return host.NewShardClerk(pool, w.book, w.ctrl)
		}
		names, hps := host.GroupServers(w.book, 1)
		_ = names
		return host.NewClerk(pool, hps)
	}
	opsCtx, cancelOps := context.WithTimeout(context.Background(), cfg.duration+120*time.Second)
	defer cancelOps()
	stopClients, stopNemesis := make(chan struct{}), make(chan struct{})
	errs := make(chan error, 64)
	w.t0 = time.Now()
	// shards installed so far, per replica: the counter restarts with the process,
	// so keep the largest value seen (a lower bound of the installs of its group)
	maxInst := map[*node]int64{}
	stopMon := make(chan struct{})
	var monWG sync.WaitGroup
	defer func() { // also on the early-return paths
		select {
		case <-stopMon:
		default:
			close(stopMon)
		}
	}()
	monWG.Add(1)
	go func() {
		defer monWG.Done()
		for {
			select {
			case <-stopMon:
				return
			case <-time.After(time.Second):
			}
			for _, n := range w.nodes {
				if st := w.status(n); st != nil && st.Migrations > maxInst[n] {
					maxInst[n] = st.Migrations
				}
			}
		}
	}()
	var wg, wgN sync.WaitGroup
	const nclients = 6
	for i := 0; i < nclients; i++ {
		wg.Add(1)
		ck := mk()
		go func() { defer wg.Done(); w.client(i, ck, keys, stopClients, opsCtx, errs) }()
	}
	if cfg.sharded {
		_, ctrlHP := host.GroupServers(w.book, 100)
		wg.Add(1)
		go func() { defer wg.Done(); w.reconfig(host.NewClerk(pool, ctrlHP), stopClients, opsCtx, errs) }()
	}
	wgN.Add(1)
	go func() { defer wgN.Done(); w.nemesis(stopNemesis) }()

	time.Sleep(cfg.duration)
	close(stopNemesis)
	wgN.Wait()
	w.repairAll()
	close(stopClients)
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case err := <-errs:
		return fail("Liveness", "%v", err)
	case <-time.After(90 * time.Second):
		return fail("Liveness", "clients still running 90 s after all faults healed")
	}
	select {
	case err := <-errs:
		return fail("Liveness", "%v", err)
	default:
	}

	// read every key back with a fresh clerk once everything is healthy: an
	// acknowledged write that was lost makes the history non-linearizable
	final := mk()
	for _, key := range keys {
		call := time.Since(w.t0)
		resp, _, err := final.Do(opsCtx, &pb.Request{Op: pb.OpType_OP_GET, Key: key})
		if err != nil {
			return fail("Liveness", "final read of %s: %v", key, err)
		}
		w.record(porcupine.Operation{ClientId: nclients, Input: linz.Input{Kind: linz.Get, Key: key}, Call: int64(call),
			Output: linz.Output{Value: resp.Value, Found: resp.Found}, Return: int64(time.Since(w.t0))}, 1)
	}
	r.durS = time.Since(w.t0).Seconds()
	close(stopMon)
	monWG.Wait()
	perGroup := map[uint32]int64{}
	for _, n := range w.nodes {
		if st := w.status(n); st != nil && n.kind == "shardkv" {
			r.configs = max(r.configs, int(st.ConfigNum))
			maxInst[n] = max(maxInst[n], st.Migrations)
		}
		perGroup[n.group] = max(perGroup[n.group], maxInst[n])
	}
	for g, v := range perGroup {
		if g != 100 {
			r.installs += int(v)
		}
	}
	w.mu.Lock()
	r.ops, r.retried, r.kills, r.leaderKills, r.links, r.reconfigs = len(w.hist), w.retried, w.kills, w.leaderKills, w.links, w.reconfigs
	hist := slices.Clone(w.hist)
	w.mu.Unlock()
	t0 := time.Now()
	v, info := linz.Check(hist, 30*time.Second)
	r.checkMs = float64(time.Since(t0).Microseconds()) / 1000
	r.result = string(v)
	if v != linz.Ok {
		base := filepath.Join(w.cfg.logs, fmt.Sprintf("%s_run%d_seed%d", r.kind, runIdx, cfg.seed))
		_ = os.MkdirAll(filepath.Dir(base), 0o755)
		_ = linz.WriteJSON(base+".json", hist)
		_ = linz.Visualize(info, base+".html")
		r.note = "history written to " + base + ".json"
	}
	return r
}

func main() {
	var cfg runCfg
	var runs int
	var out string
	flag.StringVar(&cfg.bin, "bin", "bin/kvserver", "kvserver binary")
	flag.StringVar(&cfg.work, "work", "data/chaos", "scratch directory (WALs); each run's directory is removed when it passes")
	flag.StringVar(&cfg.logs, "logs", "results/raw/failures", "where failing histories are written")
	flag.StringVar(&cfg.cores, "server-cores", "0,1", "cores the replica processes are pinned to")
	flag.DurationVar(&cfg.duration, "duration", 60*time.Second, "fault phase per run")
	flag.BoolVar(&cfg.sharded, "sharded", false, "controller + 2 replica groups instead of one 5-replica group")
	flag.Uint64Var(&cfg.seed, "seed", 1, "seed of run 1 (run i uses seed+i-1)")
	flag.IntVar(&cfg.snapBytes, "snap-bytes", 64<<10, "snapshot threshold of the replicas")
	flag.IntVar(&runs, "runs", 1, "number of runs")
	flag.StringVar(&out, "out", "", "CSV file to write the rows to")
	flag.Parse()
	bin, err := filepath.Abs(cfg.bin)
	must(err)
	cfg.bin = bin

	var cur *world
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sig
		if cur != nil {
			cur.killAll()
		}
		os.Exit(130)
	}()

	var rows []row
	ok := 0
	for i := 1; i <= runs; i++ {
		c := cfg
		c.seed = cfg.seed + uint64(i-1)
		dir, err := filepath.Abs(filepath.Join(cfg.work, fmt.Sprintf("%s_run%d", map[bool]string{false: "real", true: "sharded"}[cfg.sharded], i)))
		must(err)
		_ = os.RemoveAll(dir)
		cur = newWorld(c, dir)
		r := cur.runOne(i)
		r.seed = c.seed
		for _, n := range cur.nodes {
			n.conn.Close()
		}
		fmt.Printf("run %d/%d %s seed %d: %s ops=%d retried=%d kills=%d (leader %d) link faults=%d reconfigs=%d configs=%d checker=%.1fms load=%s %s\n",
			i, runs, r.kind, r.seed, r.result, r.ops, r.retried, r.kills, r.leaderKills, r.links, r.reconfigs, r.configs, r.checkMs, r.load, r.note)
		if r.result == "Ok" {
			ok++
			_ = os.RemoveAll(dir)
		}
		rows = append(rows, r)
		if out != "" {
			writeCSV(out, rows)
		}
	}
	fmt.Printf("%d of %d runs Ok\n", ok, runs)
	if ok != runs {
		os.Exit(1)
	}
}

func writeCSV(path string, rows []row) {
	must(os.MkdirAll(filepath.Dir(path), 0o755))
	f, err := os.Create(path)
	must(err)
	defer f.Close()
	w := csv.NewWriter(f)
	w.Write([]string{"kind", "run", "seed", "nodes", "duration_s", "ops", "keys", "retried_ops", "kills", "leader_kills", "link_faults", "reconfig_ops", "final_config", "shard_installs", "result", "checker_ms", "load_avg_1_5_15", "note"})
	for _, r := range rows {
		w.Write([]string{r.kind, strconv.Itoa(r.run), strconv.FormatUint(r.seed, 10), strconv.Itoa(r.nodes), strconv.FormatFloat(r.durS, 'f', 1, 64),
			strconv.Itoa(r.ops), strconv.Itoa(r.keys), strconv.Itoa(r.retried), strconv.Itoa(r.kills), strconv.Itoa(r.leaderKills), strconv.Itoa(r.links),
			strconv.Itoa(r.reconfigs), strconv.Itoa(r.configs), strconv.Itoa(r.installs), r.result, strconv.FormatFloat(r.checkMs, 'f', 1, 64), r.load, r.note})
	}
	w.Flush()
}
