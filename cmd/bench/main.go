// bench measures the real thing: kvserver processes on localhost, real WAL,
// real gRPC, a load generator in this process. Three modes:
//
//	bench --mode closed   --nodes 5 --fsync sync --mixes read,write --conc 1,4,16,64,256 --rep 1   closed-loop sweep
//	bench --mode open     --nodes 5 --fsync sync --mix write --rate 4000 --rep 1                   open-loop run at a fixed arrival rate
//	bench --mode failover --nodes 5 --election-ticks 30,60 --trials 20                             kill -9 the leader, time to the first committed write
//	bench --mode probe                                                                              fsync latency of this disk (128-byte append + fsync)
//
// scripts/run_bench.sh runs the whole plan (interleaving repetitions across
// configurations) and pins the servers to cores 0-1 and this process to core 2.
// Rows are appended to the CSV given by --out.
package main

import (
	"context"
	"encoding/csv"
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/dangnguyenducanh/raft-kv/internal/host"
	"github.com/dangnguyenducanh/raft-kv/internal/pb"
)

// ---- cluster of real processes ---------------------------------------------------------

type cluster struct {
	n       int
	fsync   string
	ticks   string
	cores   string
	bin     string
	dir     string
	bookF   string
	hp      []string
	procs   []*exec.Cmd
	admin   []pb.AdminClient
	conns   []*grpc.ClientConn
	servers []string
}

func newCluster(bin, work, cores string, n int, fsync, ticks string) *cluster {
	c := &cluster{n: n, fsync: fsync, ticks: ticks, cores: cores, bin: bin, procs: make([]*exec.Cmd, n)}
	dir, err := os.MkdirTemp(work, "bench-")
	must(err)
	c.dir = dir
	var ls []net.Listener
	var lines []string
	for i := 0; i < n; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		must(err)
		ls = append(ls, l)
		c.hp = append(c.hp, l.Addr().String())
		lines = append(lines, fmt.Sprintf("g1/n%d=%s", i+1, c.hp[i]))
	}
	for _, l := range ls {
		l.Close()
	}
	c.bookF = filepath.Join(dir, "book.txt")
	must(os.WriteFile(c.bookF, []byte(strings.Join(lines, "\n")+"\n"), 0o644))
	for i := 0; i < n; i++ {
		conn, err := grpc.NewClient(c.hp[i], grpc.WithTransportCredentials(insecure.NewCredentials()))
		must(err)
		c.conns = append(c.conns, conn)
		c.admin = append(c.admin, pb.NewAdminClient(conn))
		c.start(i)
	}
	c.servers = c.hp
	return c
}

func (c *cluster) start(i int) {
	// --admin only to read terms and counters; its fault wrapper is a pass-through
	// (a mutex and a map lookup per message).
	cmd := exec.Command("taskset", "-c", c.cores, c.bin, "--kind", "kv", "--group", "1", "--id", fmt.Sprint(i+1),
		"--book", c.bookF, "--data", filepath.Join(c.dir, fmt.Sprintf("n%d", i+1)), "--admin",
		"--fsync", c.fsync, "--election-ticks", c.ticks)
	lf, err := os.OpenFile(filepath.Join(c.dir, fmt.Sprintf("n%d.log", i+1)), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	must(err)
	cmd.Stdout, cmd.Stderr = lf, lf
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	must(cmd.Start())
	go func() { cmd.Wait(); lf.Close() }()
	c.procs[i] = cmd
}

func (c *cluster) kill(i int) {
	if c.procs[i] != nil {
		_ = syscall.Kill(-c.procs[i].Process.Pid, syscall.SIGKILL) // kill -9, whole process group
		c.procs[i] = nil
	}
}

func (c *cluster) stop() {
	for i := range c.procs {
		c.kill(i)
	}
	for _, cn := range c.conns {
		cn.Close()
	}
	time.Sleep(200 * time.Millisecond)
	os.RemoveAll(c.dir)
}

func (c *cluster) status(i int) *pb.StatusResp {
	if c.procs[i] == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	st, err := c.admin[i].Status(ctx, &pb.StatusReq{})
	if err != nil {
		return nil
	}
	return st
}

func (c *cluster) statuses() []*pb.StatusResp {
	out := make([]*pb.StatusResp, c.n)
	for i := range out {
		out[i] = c.status(i)
	}
	return out
}

// leader returns the index of the replica that says it is leader with the
// highest term, or -1.
func (c *cluster) leader() int {
	best, bt := -1, uint64(0)
	for i, st := range c.statuses() {
		if st != nil && st.Role == "leader" && (best < 0 || st.Term > bt) {
			best, bt = i, st.Term
		}
	}
	return best
}

func (c *cluster) waitLeader(d time.Duration) int {
	end := time.Now().Add(d)
	for time.Now().Before(end) {
		if l := c.leader(); l >= 0 {
			return l
		}
		time.Sleep(50 * time.Millisecond)
	}
	log.Fatalf("bench: no leader within %v", d)
	return -1
}

// counters: highest term and sum of compactions over the live replicas.
func (c *cluster) counters() (term uint64, compactions int64) {
	for _, st := range c.statuses() {
		if st != nil {
			term = max(term, st.Term)
			compactions += st.Compactions
		}
	}
	return
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func loadavg() string {
	b, _ := os.ReadFile("/proc/loadavg")
	f := strings.Fields(string(b))
	if len(f) >= 3 {
		return strings.Join(f[:3], " ")
	}
	return ""
}

// ---- workload ----------------------------------------------------------------------

const keySpace = 10000

type workload struct {
	pool      *host.Pool
	servers   []string
	writeFrac float64
	value     string
}

func (w *workload) request(rnd *rand.Rand) *pb.Request {
	key := fmt.Sprintf("key%05d", rnd.IntN(keySpace))
	if rnd.Float64() < w.writeFrac {
		return &pb.Request{Op: pb.OpType_OP_PUT, Key: key, Value: w.value}
	}
	return &pb.Request{Op: pb.OpType_OP_GET, Key: key}
}

// worker owns one clerk; after a deadline the clerk is replaced (it may have an
// outstanding request).
type worker struct {
	w   *workload
	ck  *host.Clerk
	rnd *rand.Rand
}

func (w *workload) newWorker(seed uint64) *worker {
	return &worker{w: w, ck: host.NewClerk(w.pool, w.servers), rnd: rand.New(rand.NewPCG(seed, 0x6b76))}
}

// do runs one operation; ok is false if it missed the deadline.
func (k *worker) do(deadline time.Duration) bool {
	ctx, cancel := context.WithTimeout(context.Background(), deadline)
	defer cancel()
	_, _, err := k.ck.Do(ctx, k.w.request(k.rnd))
	if err != nil {
		k.ck = host.NewClerk(k.w.pool, k.w.servers)
		return false
	}
	return true
}

// preload writes every key once so reads find a value.
func (w *workload) preload(seedBase uint64) {
	var next atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < 64; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ck := host.NewClerk(w.pool, w.servers)
			for {
				i := int(next.Add(1) - 1)
				if i >= keySpace {
					return
				}
				req := &pb.Request{Op: pb.OpType_OP_PUT, Key: fmt.Sprintf("key%05d", i), Value: w.value}
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				_, _, err := ck.Do(ctx, req)
				cancel()
				must(err)
			}
		}()
	}
	wg.Wait()
}

// ---- measurement -------------------------------------------------------------------

type sample struct{ end, lat time.Duration } // end: completion offset from t0

type stats struct {
	ops, errs                    int
	thrpt                        float64
	p50, p90, p99, p999, max, mu float64 // ms
}

func summarize(samples []sample, errs int, from, to time.Duration) stats {
	var lat []float64
	for _, s := range samples {
		if s.end >= from && s.end < to {
			lat = append(lat, float64(s.lat)/1e6)
		}
	}
	slices.Sort(lat)
	st := stats{ops: len(lat), errs: errs, thrpt: float64(len(lat)) / (to - from).Seconds()}
	if len(lat) == 0 {
		return st
	}
	pct := func(p float64) float64 { // nearest rank
		i := int(math.Ceil(p*float64(len(lat)))) - 1
		return lat[max(0, min(i, len(lat)-1))]
	}
	st.p50, st.p90, st.p99, st.p999, st.max = pct(.5), pct(.9), pct(.99), pct(.999), lat[len(lat)-1]
	sum := 0.0
	for _, v := range lat {
		sum += v
	}
	st.mu = sum / float64(len(lat))
	return st
}

// closedLoop: conc workers, each issues its next operation when the last one returned.
func closedLoop(w *workload, conc int, warm, measure time.Duration, seed uint64) stats {
	t0 := time.Now()
	stop := warm + measure
	var mu sync.Mutex
	var all []sample
	var errs atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < conc; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			k := w.newWorker(seed*1000 + uint64(g))
			var mine []sample
			for time.Since(t0) < stop {
				s := time.Now()
				if !k.do(5 * time.Second) {
					errs.Add(1)
					continue
				}
				e := time.Now()
				mine = append(mine, sample{e.Sub(t0), e.Sub(s)})
			}
			mu.Lock()
			all = append(all, mine...)
			mu.Unlock()
		}()
	}
	wg.Wait()
	return summarize(all, int(errs.Load()), warm, stop)
}

// openLoop: operation i is due at t0 + i/rate whether or not the earlier ones
// returned, and its latency counts from that intended time, so a stall that
// delays later operations shows up in their latency (no coordinated omission).
func openLoop(w *workload, rate float64, workers int, warm, measure time.Duration, seed uint64) stats {
	t0 := time.Now()
	stop := warm + measure
	interval := time.Duration(float64(time.Second) / rate)
	var next atomic.Int64
	var mu sync.Mutex
	var all []sample
	var errs atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			k := w.newWorker(seed*1000 + uint64(g))
			var mine []sample
			for {
				i := next.Add(1) - 1
				due := time.Duration(i) * interval
				if due >= stop {
					break
				}
				if d := due - time.Since(t0); d > 0 {
					time.Sleep(d)
				}
				if !k.do(10 * time.Second) {
					errs.Add(1)
					continue
				}
				e := time.Since(t0)
				mine = append(mine, sample{e, e - due})
			}
			mu.Lock()
			all = append(all, mine...)
			mu.Unlock()
		}()
	}
	wg.Wait()
	return summarize(all, int(errs.Load()), warm, stop)
}

// ---- CSV ---------------------------------------------------------------------------

var benchHeader = []string{"mode", "nodes", "mix", "fsync", "value_bytes", "clients", "target_rate", "rep", "ops", "errors",
	"throughput_ops_s", "mean_ms", "p50_ms", "p90_ms", "p99_ms", "p999_ms", "max_ms", "term_bumps", "compactions",
	"election_ticks", "headline", "load_start", "load_end", "unix_time"}

func appendCSV(path string, header []string, row []string) {
	_, err := os.Stat(path)
	fresh := err != nil
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	must(err)
	defer f.Close()
	cw := csv.NewWriter(f)
	if fresh {
		must(cw.Write(header))
	}
	must(cw.Write(row))
	cw.Flush()
	must(cw.Error())
}

func f2(v float64) string { return strconv.FormatFloat(v, 'f', 3, 64) }

// ---- main --------------------------------------------------------------------------

func main() {
	mode := flag.String("mode", "closed", "closed | open | failover | probe")
	bin := flag.String("bin", "bin/kvserver", "kvserver binary")
	work := flag.String("work", "data", "directory for the replicas' data (deleted after each run)")
	cores := flag.String("server-cores", "0,1", "cores of the replica processes")
	nodes := flag.Int("nodes", 5, "replicas in the group")
	fsync := flag.String("fsync", "sync", "sync | none")
	ticks := flag.String("election-ticks", "30,60", "election timeout range in ticks of 10 ms")
	mixes := flag.String("mixes", "read,write", "closed mode: read (90% Get) and/or write (90% Put)")
	mix := flag.String("mix", "write", "open mode: read | write")
	conc := flag.String("conc", "1,4,16,64,256,1024", "closed mode: client concurrency levels")
	valBytes := flag.Int("value-bytes", 128, "value size")
	warm := flag.Duration("warm", 5*time.Second, "warm-up before measuring")
	measure := flag.Duration("measure", 30*time.Second, "measured period")
	rate := flag.Float64("rate", 0, "open mode: arrival rate in ops/s")
	peakFrom := flag.String("peak-from", "", "open mode: take the rate from this bench CSV (best closed-loop median for this config)")
	fraction := flag.Float64("fraction", 0.7, "open mode with --peak-from: fraction of the peak")
	workers := flag.Int("workers", 2048, "open mode: client goroutines that issue the arrivals (must exceed rate x latency, else the client itself queues)")
	headline := flag.Bool("headline", false, "mark the rows as the headline measurement")
	trials := flag.Int("trials", 20, "failover mode: leader kills")
	rep := flag.Int("rep", 1, "repetition number (for interleaving)")
	out := flag.String("out", "results/bench.csv", "CSV to append to")
	flag.Parse()

	if *mode == "probe" {
		probe(*work)
		return
	}
	must(os.MkdirAll(*work, 0o755))
	if *mode == "failover" {
		failover(*bin, *work, *cores, *nodes, *ticks, *trials, *out)
		return
	}
	c := newCluster(*bin, *work, *cores, *nodes, *fsync, *ticks)
	defer c.stop()
	c.waitLeader(10 * time.Second)
	pool := host.NewPool()
	defer pool.Close()
	w := &workload{pool: pool, servers: c.servers, value: strings.Repeat("v", *valBytes)}
	w.preload(uint64(*rep))
	time.Sleep(time.Second)

	emit := func(mixName string, clients int, tr float64, st stats, t0, t1 uint64, c0, c1 int64, l0, l1 string) {
		hl := "0"
		if *headline {
			hl = "1"
		}
		appendCSV(*out, benchHeader, []string{*mode, fmt.Sprint(*nodes), mixName, *fsync, fmt.Sprint(*valBytes), fmt.Sprint(clients),
			f2(tr), fmt.Sprint(*rep), fmt.Sprint(st.ops), fmt.Sprint(st.errs), f2(st.thrpt), f2(st.mu), f2(st.p50), f2(st.p90),
			f2(st.p99), f2(st.p999), f2(st.max), fmt.Sprint(t1 - t0), fmt.Sprint(c1 - c0), strings.ReplaceAll(*ticks, ",", "-"), hl, l0, l1,
			fmt.Sprint(time.Now().Unix())})
		fmt.Printf("%s n=%d %s fsync=%s clients=%d rate=%.0f rep=%d: %d ops, %.0f ops/s, p50 %.2f p99 %.2f ms, errors %d, term bumps %d, load %s\n",
			*mode, *nodes, mixName, *fsync, clients, tr, *rep, st.ops, st.thrpt, st.p50, st.p99, st.errs, t1-t0, l1)
	}
	measureOne := func(mixName string, clients int, tr float64, run func() stats) {
		w.writeFrac = map[string]float64{"read": 0.1, "write": 0.9}[mixName]
		t0, c0 := c.counters()
		l0 := loadavg()
		st := run()
		t1, c1 := c.counters()
		emit(mixName, clients, tr, st, t0, t1, c0, c1, l0, loadavg())
	}

	switch *mode {
	case "closed":
		for _, m := range strings.Split(*mixes, ",") {
			for _, cs := range strings.Split(*conc, ",") {
				n, err := strconv.Atoi(cs)
				must(err)
				measureOne(m, n, 0, func() stats { return closedLoop(w, n, *warm, *measure, uint64(*rep)) })
			}
		}
	case "open":
		r := *rate
		if *peakFrom != "" {
			r = *fraction * peakOf(*peakFrom, *nodes, *mix, *fsync, *valBytes)
		}
		if r <= 0 {
			log.Fatal("bench: open mode needs --rate or --peak-from")
		}
		measureOne(*mix, *workers, r, func() stats { return openLoop(w, r, *workers, *warm, *measure, uint64(*rep)) })
	default:
		log.Fatalf("bench: unknown mode %q", *mode)
	}
}

// peakOf reads a closed-loop CSV and returns the best throughput over the
// concurrency levels, each level taken as the median of its repetitions.
func peakOf(path string, nodes int, mix, fsync string, valBytes int) float64 {
	f, err := os.Open(path)
	must(err)
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	must(err)
	col := map[string]int{}
	for i, h := range rows[0] {
		col[h] = i
	}
	byConc := map[string][]float64{}
	for _, r := range rows[1:] {
		if r[col["mode"]] == "closed" && r[col["nodes"]] == fmt.Sprint(nodes) && r[col["mix"]] == mix && r[col["fsync"]] == fsync &&
			r[col["value_bytes"]] == fmt.Sprint(valBytes) {
			v, _ := strconv.ParseFloat(r[col["throughput_ops_s"]], 64)
			byConc[r[col["clients"]]] = append(byConc[r[col["clients"]]], v)
		}
	}
	best := 0.0
	for _, vs := range byConc {
		slices.Sort(vs)
		best = max(best, vs[len(vs)/2])
	}
	return best
}

// ---- failover ----------------------------------------------------------------------

var failoverHeader = []string{"nodes", "election_ticks", "load", "trial", "failover_ms", "killed", "term_bumps", "load_avg", "unix_time"}

// failover kills the leader with SIGKILL and measures the time until a write
// is committed again. A prober sends Puts one at a time (same client id and
// sequence number until one succeeds, so a retry is not applied twice) and
// tries the next replica after NOT_LEADER or a 200 ms timeout. The failover
// time is the completion time of the first success whose request was SENT
// after the kill, minus the kill time (a success whose request left before
// the kill was acknowledged by the old leader).
func failover(bin, work, cores string, nodes int, ticks string, trials int, out string) {
	c := newCluster(bin, work, cores, nodes, "sync", ticks)
	defer c.stop()
	c.waitLeader(10 * time.Second)
	pool := host.NewPool()
	defer pool.Close()
	w := &workload{pool: pool, servers: c.servers, value: strings.Repeat("v", 128), writeFrac: 1}
	w.preload(1)

	// background load for the "loaded" half: 16 closed-loop writers for the rest of the run
	var loadOn atomic.Bool
	var quit atomic.Bool
	for g := 0; g < 16; g++ {
		go func() {
			k := w.newWorker(uint64(9000 + g))
			for !quit.Load() {
				if !loadOn.Load() {
					time.Sleep(20 * time.Millisecond)
					continue
				}
				k.do(3 * time.Second)
			}
		}()
	}
	defer quit.Store(true)

	probeID := rand.Uint64() | 1
	var seq uint64
	for t := 0; t < trials; t++ {
		loaded := t%2 == 1
		loadOn.Store(loaded)
		c.waitLeader(15 * time.Second)
		time.Sleep(time.Second) // let the previous restart settle
		l := c.waitLeader(15 * time.Second)
		term0, _ := c.counters()
		time.Sleep(300 * time.Millisecond)

		var killedAt atomic.Int64 // unix ns, 0 until the kill
		res := make(chan time.Duration, 1)
		stopProbe := make(chan struct{})
		go func() {
			target := l
			seq++
			req := &pb.Request{ClientId: probeID, Seq: seq, Op: pb.OpType_OP_PUT, Key: "probe", Value: "x"}
			for {
				select {
				case <-stopProbe:
					return
				default:
				}
				sent := time.Now()
				resp := pool.Do(c.hp[target], req, 200*time.Millisecond)
				done := time.Now()
				ka := killedAt.Load()
				if resp != nil && resp.Err == pb.Err_OK {
					if ka != 0 && sent.UnixNano() >= ka {
						res <- time.Duration(done.UnixNano() - ka)
						return
					}
					seq++ // an ordinary write before the kill: next one
					req = &pb.Request{ClientId: probeID, Seq: seq, Op: pb.OpType_OP_PUT, Key: "probe", Value: "x"}
					continue
				}
				if resp != nil && resp.Err == pb.Err_NOT_LEADER && resp.LeaderHint != 0 && int(resp.LeaderHint) <= c.n {
					target = int(resp.LeaderHint) - 1
				} else {
					target = (target + 1) % c.n
				}
				time.Sleep(5 * time.Millisecond)
			}
		}()
		time.Sleep(200 * time.Millisecond) // prober is running steadily
		killedAt.Store(time.Now().UnixNano())
		c.kill(l)
		var d time.Duration
		select {
		case d = <-res:
		case <-time.After(30 * time.Second):
			log.Fatalf("bench: no committed write 30 s after killing the leader (trial %d)", t)
		}
		close(stopProbe)
		term1, _ := c.counters()
		kind := "quiescent"
		if loaded {
			kind = "loaded"
		}
		appendCSV(out, failoverHeader, []string{fmt.Sprint(nodes), strings.ReplaceAll(ticks, ",", "-"), kind, fmt.Sprint(t), f2(float64(d) / 1e6), fmt.Sprint(l + 1),
			fmt.Sprint(term1 - term0), loadavg(), fmt.Sprint(time.Now().Unix())})
		fmt.Printf("failover n=%d ticks=%s %s trial %d: %.1f ms (killed n%d, term bumps %d) load %s\n", nodes, ticks, kind, t,
			float64(d)/1e6, l+1, term1-term0, loadavg())
		c.start(l) // the killed replica restarts from its WAL
	}
}

// ---- fsync probe -------------------------------------------------------------------

// probe appends 128 bytes and fsyncs, 300 times, in the data directory; this is
// what one group commit costs on this disk.
func probe(dir string) {
	must(os.MkdirAll(dir, 0o755))
	f, err := os.OpenFile(filepath.Join(dir, ".fsync_probe"), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	must(err)
	defer os.Remove(f.Name())
	defer f.Close()
	buf := make([]byte, 128)
	var lat []float64
	for i := 0; i < 300; i++ {
		s := time.Now()
		_, err := f.Write(buf)
		must(err)
		must(f.Sync())
		lat = append(lat, float64(time.Since(s))/1e6)
	}
	slices.Sort(lat)
	sum := 0.0
	for _, v := range lat {
		sum += v
	}
	fmt.Printf("fsync probe (128-byte append + fsync, 300 times): mean %.2f ms, median %.2f ms, p99 %.2f ms, max %.2f ms, load average %s\n",
		sum/300, lat[150], lat[296], lat[299], loadavg())
}
