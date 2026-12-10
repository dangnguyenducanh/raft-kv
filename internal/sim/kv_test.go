package sim

import (
	"encoding/csv"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dangnguyenducanh/raft-kv/internal/linz"
)

// Seeds per (threshold, profile) for the KV tests: `go test ./...` uses 10;
// scripts/run_tests_full.sh uses RAFTKV_KV_SEEDS=300 (7 profiles x 2 snapshot
// settings x 300 seeds = 4200 histories) and RAFTKV_CATCHUP_SEEDS=300.
func envInt(name string, def int) int {
	if v := os.Getenv(name); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			panic(name + " must be a positive integer")
		}
		return n
	}
	return def
}

const (
	noCompaction = 1 << 20 // 1 MiB: a simulated run never reaches it
	tinySnapshot = 4096    // SPEC 5.8: compaction and InstallSnapshot happen constantly
)

// kvRun is one KV run plus Porcupine's verdict on its history.
type kvRun struct {
	Result
	verdict linz.Verdict
	checkMs float64
}

// runKV runs the simulator and checks the history. An Illegal history is
// written to results/raw/failures (JSON, and the HTML page of Porcupine).
func runKV(p Params) kvRun {
	p.KV = true
	r := Run(p)
	out := kvRun{Result: r, verdict: linz.Ok}
	if r.Failure != nil {
		return out
	}
	t0 := time.Now()
	v, info := linz.Check(r.History, 30*time.Second)
	out.verdict, out.checkMs = v, float64(time.Since(t0).Microseconds())/1000
	if v == linz.Illegal {
		dir := filepath.Join(repoRoot(), "results", "raw", "failures")
		_ = os.MkdirAll(dir, 0o755)
		base := filepath.Join(dir, fmt.Sprintf("linz_%s_seed%d_snap%d", p.Profile, p.Seed, p.SnapBytes))
		_ = linz.WriteJSON(base+".json", r.History)
		_ = linz.Visualize(info, base+".html")
	}
	return out
}

func runKVMany(ps []Params) []kvRun {
	out := make([]kvRun, len(ps))
	done := make(chan struct{})
	next := make(chan int)
	for w := 0; w < workers(); w++ {
		go func() {
			for i := range next {
				out[i] = runKV(ps[i])
			}
			done <- struct{}{}
		}()
	}
	for i := range ps {
		next <- i
	}
	close(next)
	for w := 0; w < workers(); w++ {
		<-done
	}
	return out
}

func kvParams(seeds int, snap int, profiles []Profile) []Params {
	var ps []Params
	for seed := uint64(1); seed <= uint64(seeds); seed++ {
		for _, p := range profiles {
			ps = append(ps, Params{Seed: seed, Profile: p, SnapBytes: snap})
		}
	}
	return ps
}

// TestLinearizableKV: every client history of every run is linearizable.
// Two groups: the log never compacts (1 MiB threshold), and it compacts every
// few dozen entries (4 KiB). 3 and 5 nodes alternate with the seed; seven
// profiles. SPEC M3 a and M4 b.
func TestLinearizableKV(t *testing.T) {
	seeds := envInt("RAFTKV_KV_SEEDS", 10)
	groups := []struct {
		name string
		snap int
	}{{"no-compaction", noCompaction}, {"4KiB", tinySnapshot}}
	type rowT struct {
		p Params
		r kvRun
	}
	var rows []rowT
	ok, illegal, unknown, withCross, total, suffixKept := 0, 0, 0, 0, 0, 0
	for _, g := range groups {
		ps := kvParams(seeds, g.snap, KVProfiles)
		rs := runKVMany(ps)
		gOK, gCompact, gCross := 0, 0, 0
		for i, r := range rs {
			rows = append(rows, rowT{ps[i], r})
			total++
			switch {
			case r.Failure != nil:
				t.Errorf("%s seed %d snap %d: %s\n  reproduce: RAFTKV_REPLAY_KV=%s:%d:%d go test ./internal/sim -run TestReplayKV -v -count=1", ps[i].Profile, ps[i].Seed, ps[i].SnapBytes, r.Failure, ps[i].Profile, ps[i].Seed, ps[i].SnapBytes)
				continue
			case r.verdict == linz.Illegal:
				illegal++
				t.Errorf("%s seed %d snap %d: history is NOT linearizable (see results/raw/failures)", ps[i].Profile, ps[i].Seed, ps[i].SnapBytes)
			case r.verdict == linz.Unknown:
				unknown++
				t.Errorf("%s seed %d snap %d: Porcupine timed out", ps[i].Profile, ps[i].Seed, ps[i].SnapBytes)
			default:
				ok++
				gOK++
			}
			suffixKept += r.Stats.SnapSuffixKept
			if r.Stats.Compactions > 0 {
				gCompact++
			}
			if r.Stats.KVRetryCross > 0 {
				gCross++
				withCross++
			}
		}
		t.Logf("group %s: %d histories, %d Ok, %d runs with >= 1 compaction, %d runs with a retry that crossed a leader change", g.name, len(rs), gOK, gCompact, gCross)
		if g.snap == tinySnapshot && gCompact != len(rs) {
			t.Errorf("group %s: only %d of %d runs compacted at least once", g.name, gCompact, len(rs))
		}
	}
	t.Logf("TOTAL %d histories (%d seeds x %d profiles x %d snapshot settings): Ok %d, Illegal %d, Unknown %d; runs with a retry across a leader change: %d (%.0f%%)",
		total, seeds, len(KVProfiles), len(groups), ok, illegal, unknown, withCross, 100*float64(withCross)/float64(total))
	t.Logf("InstallSnapshot messages that reached a follower holding entries beyond the snapshot (the case of Figure 13 rule 6): %d", suffixKept)
	if seeds >= 100 && suffixKept == 0 {
		t.Error("the suffix-retention case never happened: the SnapshotSuffix check is vacuous")
	}
	if float64(withCross) < 0.2*float64(total) {
		t.Errorf("only %d of %d histories contain a retry that crossed a leader change (SPEC: >= 20%%)", withCross, total)
	}

	if os.Getenv("RAFTKV_WRITE_RESULTS") != "1" {
		return
	}
	f, err := os.Create(filepath.Join(repoRoot(), "results", "linearizability.csv"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	w := csv.NewWriter(f)
	w.Write([]string{"kind", "seed", "profile", "nodes", "snapshot_threshold_bytes", "ops", "keys", "retried_ops", "retried_across_leader_change",
		"compactions", "snapshots_installed", "snapshot_suffix_kept", "result", "checker_ms"})
	for _, x := range rows {
		r := x.r
		w.Write([]string{"sim", strconv.FormatUint(x.p.Seed, 10), string(x.p.Profile), strconv.Itoa(r.Nodes), strconv.Itoa(x.p.SnapBytes),
			strconv.Itoa(len(r.History)), strconv.Itoa(r.Keys), strconv.Itoa(r.Stats.KVRetried), strconv.Itoa(r.Stats.KVRetryCross),
			strconv.Itoa(r.Stats.Compactions), strconv.Itoa(r.Stats.SnapsInst), strconv.Itoa(r.Stats.SnapSuffixKept), string(r.verdict), strconv.FormatFloat(r.checkMs, 'f', 2, 64)})
	}
	w.Flush()
	if err := w.Error(); err != nil {
		t.Fatal(err)
	}
	t.Logf("wrote results/linearizability.csv (%d rows)", len(rows))
}

// TestSnapshotCatchUp: a follower is cut off, the others compact their logs
// beyond what it has, it reconnects and must catch up through InstallSnapshot
// (counted by the follower's own counter) and end with the same key-value
// store as the leader (the run's final check compares the stores and the
// state hashes of all nodes). SPEC M4 a.
func TestSnapshotCatchUp(t *testing.T) {
	seeds := envInt("RAFTKV_CATCHUP_SEEDS", 20)
	ps := kvParams(seeds, tinySnapshot, []Profile{Catchup})
	rs := runKVMany(ps)
	type agg struct{ runs, ran, installs, ok int }
	by := map[int]*agg{}
	for i, r := range rs {
		a := by[r.Nodes]
		if a == nil {
			a = &agg{}
			by[r.Nodes] = a
		}
		a.runs++
		if r.Failure != nil {
			t.Errorf("seed %d (%d nodes): %s", ps[i].Seed, r.Nodes, r.Failure)
			continue
		}
		if r.Stats.CatchupRan != 1 {
			t.Errorf("seed %d (%d nodes): the scenario did not happen (no compaction past the cut-off follower)", ps[i].Seed, r.Nodes)
			continue
		}
		a.ran++
		a.installs += r.Stats.CatchupInstalled
		if r.Stats.CatchupInstalled < 1 {
			t.Errorf("seed %d: follower installed no snapshot", ps[i].Seed)
		}
		if r.verdict == linz.Ok {
			a.ok++
		} else {
			t.Errorf("seed %d: history verdict %s", ps[i].Seed, r.verdict)
		}
	}
	for _, n := range []int{3, 5} {
		if a := by[n]; a != nil {
			t.Logf("%d nodes: %d runs, scenario ran in %d, %d snapshots installed by the cut-off follower, %d histories Ok", n, a.runs, a.ran, a.installs, a.ok)
		}
	}
	if os.Getenv("RAFTKV_WRITE_RESULTS") != "1" {
		return
	}
	f, err := os.Create(filepath.Join(repoRoot(), "results", "snapshot_catchup.csv"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	w := csv.NewWriter(f)
	w.Write([]string{"nodes", "seeds", "scenario_ran", "snapshots_installed_by_follower", "linearizable_histories_ok", "snapshot_threshold_bytes"})
	for _, n := range []int{3, 5} {
		if a := by[n]; a != nil {
			w.Write([]string{strconv.Itoa(n), strconv.Itoa(a.runs), strconv.Itoa(a.ran), strconv.Itoa(a.installs), strconv.Itoa(a.ok), strconv.Itoa(tinySnapshot)})
		}
	}
	w.Flush()
}

// RAFTKV_REPLAY_KV=<profile>:<seed>:<snapBytes> replays one KV run.
func TestReplayKV(t *testing.T) {
	v := os.Getenv("RAFTKV_REPLAY_KV")
	if v == "" {
		t.Skip("set RAFTKV_REPLAY_KV=<profile>:<seed>:<snapBytes>")
	}
	f := strings.Split(v, ":")
	if len(f) != 3 {
		t.Fatal("RAFTKV_REPLAY_KV must be <profile>:<seed>:<snapBytes>")
	}
	seed, err1 := strconv.ParseUint(f[1], 10, 64)
	snap, err2 := strconv.Atoi(f[2])
	if err1 != nil || err2 != nil {
		t.Fatal("bad seed or snapBytes")
	}
	r := runKV(Params{Seed: seed, Profile: Profile(f[0]), SnapBytes: snap})
	t.Logf("nodes=%d ops=%d verdict=%s trace-hash=%x stats=%+v", r.Nodes, len(r.History), r.verdict, r.TraceHash, r.Stats)
	if r.Failure != nil {
		t.Fatalf("%s\n%s", r.Failure, r.Trace)
	}
	if r.verdict != linz.Ok {
		t.Fatalf("verdict %s", r.verdict)
	}
}

// The same seed gives the same KV run: trace hash and history.
func TestKVDeterminism(t *testing.T) {
	var ps []Params
	for seed := uint64(1); seed <= 60; seed++ {
		ps = append(ps, Params{Seed: seed, Profile: KVProfiles[seed%uint64(len(KVProfiles))], KV: true, SnapBytes: tinySnapshot})
	}
	a, b := runMany(ps), runMany(ps)
	for i := range ps {
		if a[i].TraceHash != b[i].TraceHash || len(a[i].History) != len(b[i].History) {
			t.Errorf("seed %d profile %s: two runs differ (%x vs %x)", ps[i].Seed, ps[i].Profile, a[i].TraceHash, b[i].TraceHash)
		}
	}
}
