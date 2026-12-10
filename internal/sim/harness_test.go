package sim

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"github.com/dangnguyenducanh/raft-kv/internal/linz"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// Number of seeds per profile. `go test ./...` uses 25; the full suite uses
// RAFTKV_SEEDS=500 (scripts/run_tests_full.sh).
func seedCount() int {
	if v := os.Getenv("RAFTKV_SEEDS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			panic("RAFTKV_SEEDS must be a positive integer")
		}
		return n
	}
	return 25
}

func workers() int { return max(1, min(runtime.GOMAXPROCS(0), 3)) }

// repoRoot finds the module root (tests run in the package directory).
func repoRoot() string {
	d, _ := os.Getwd()
	for {
		if _, err := os.Stat(filepath.Join(d, "go.mod")); err == nil {
			return d
		}
		p := filepath.Dir(d)
		if p == d {
			panic("go.mod not found")
		}
		d = p
	}
}

// runMany runs the given params on a few workers; results keep the input order.
func runMany(ps []Params) []Result {
	out := make([]Result, len(ps))
	var wg sync.WaitGroup
	next := make(chan int)
	for w := 0; w < workers(); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				out[i] = Run(ps[i])
			}
		}()
	}
	for i := range ps {
		next <- i
	}
	close(next)
	wg.Wait()
	return out
}

var (
	sweepOnce sync.Once
	sweepRes  []Result
)

// sweep runs every (seed, profile) once; the safety tests share the result
// because each run checks all properties at once and reports the class of the
// first violation.
func sweep() []Result {
	sweepOnce.Do(func() {
		var ps []Params
		for seed := uint64(1); seed <= uint64(seedCount()); seed++ {
			for _, p := range Profiles {
				ps = append(ps, Params{Seed: seed, Profile: p})
			}
		}
		sweepRes = runMany(ps)
		for _, r := range sweepRes {
			if r.Failure != nil {
				saveFailure("sweep", r)
			}
		}
	})
	return sweepRes
}

func saveFailure(test string, r Result) {
	dir := filepath.Join(repoRoot(), "results", "raw", "failures")
	_ = os.MkdirAll(dir, 0o755)
	name := fmt.Sprintf("%s_%s_%s_seed%d.txt", test, r.Failure.Class, r.Params.Profile, r.Params.Seed)
	body := fmt.Sprintf("%s\nseed=%d profile=%s nodes=%d\nreproduce: RAFTKV_REPLAY=%s:%d go test ./internal/sim -run TestReplay -v -count=1\n\ntrace tail:\n%s",
		r.Failure, r.Params.Seed, r.Params.Profile, r.Nodes, r.Params.Profile, r.Params.Seed, r.Trace)
	_ = os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644)
}

// safetyTests maps each test to the failure classes it is responsible for.
var safetyTests = []struct {
	name    string
	classes []string
}{
	{"TestElectionSafety", []string{"ElectionSafety"}},
	{"TestLogMatching", []string{"LogMatching", "LeaderAppendOnly", "SnapshotSuffix"}},
	{"TestLeaderCompleteness", []string{"LeaderCompleteness"}},
	{"TestStateMachineSafety", []string{"StateMachineSafety", "Monotonicity"}},
	{"TestDurabilityOfAcks", []string{"DurabilityOfAcks"}},
	{"TestLiveness", []string{"Liveness"}},
}

func checkClasses(t *testing.T, classes ...string) {
	t.Helper()
	runs, bad := 0, 0
	for _, r := range sweep() {
		runs++
		if r.Failure != nil && slices.Contains(classes, r.Failure.Class) {
			bad++
			if bad <= 5 {
				t.Errorf("%s seed %d profile %s (%d nodes): %s\n  reproduce: RAFTKV_REPLAY=%s:%d go test ./internal/sim -run TestReplay -v -count=1",
					r.Failure.Class, r.Params.Seed, r.Params.Profile, r.Nodes, r.Failure, r.Params.Profile, r.Params.Seed)
			}
		}
	}
	if bad > 5 {
		t.Errorf("... and %d more", bad-5)
	}
	t.Logf("%d runs (%d seeds x %d profiles), %d violations of %v", runs, seedCount(), len(Profiles), bad, classes)
}

func TestElectionSafety(t *testing.T) { checkClasses(t, "ElectionSafety") }
func TestLogMatching(t *testing.T) {
	checkClasses(t, "LogMatching", "LeaderAppendOnly", "SnapshotSuffix")
}
func TestLeaderCompleteness(t *testing.T) { checkClasses(t, "LeaderCompleteness") }
func TestStateMachineSafety(t *testing.T) { checkClasses(t, "StateMachineSafety", "Monotonicity") }
func TestDurabilityOfAcks(t *testing.T)   { checkClasses(t, "DurabilityOfAcks") }
func TestLiveness(t *testing.T)           { checkClasses(t, "Liveness") }
func TestNoPanics(t *testing.T)           { checkClasses(t, "Panic") }

// A harness that silently injects nothing would pass everything: check that
// each profile really produced its faults, and that snapshots, elections and
// restarts were exercised.
func TestFaultsAreInjected(t *testing.T) {
	tot := map[Profile]*Stats{}
	for _, r := range sweep() {
		s := tot[r.Params.Profile]
		if s == nil {
			s = &Stats{}
			tot[r.Params.Profile] = s
		}
		s.Drops += r.Stats.Drops
		s.Dups += r.Stats.Dups
		s.Crashes += r.Stats.Crashes
		s.PowerLosses += r.Stats.PowerLosses
		s.Partitions += r.Stats.Partitions
		s.Pauses += r.Stats.Pauses
		s.Elections += r.Stats.Elections
		s.SnapsInst += r.Stats.SnapsInst
		s.Compactions += r.Stats.Compactions
		s.Commits += r.Stats.Commits
		s.Fig8Rounds += r.Stats.Fig8Rounds
	}
	need := func(p Profile, name string, v int) {
		if v == 0 {
			t.Errorf("profile %s injected no %s", p, name)
		}
	}
	for _, p := range Profiles {
		s := tot[p]
		need(p, "commits", s.Commits)
		need(p, "compactions", s.Compactions)
		switch p {
		case Lossy:
			need(p, "drops", s.Drops)
			need(p, "duplicates", s.Dups)
			need(p, "snapshot installs", s.SnapsInst)
		case Partitions:
			need(p, "partitions", s.Partitions)
			need(p, "elections", s.Elections)
		case Crashes:
			need(p, "crashes", s.Crashes)
			need(p, "power losses", s.PowerLosses)
			need(p, "pauses", s.Pauses)
		case Chaos:
			need(p, "drops", s.Drops)
			need(p, "crashes", s.Crashes)
			need(p, "partitions", s.Partitions)
		case Figure8:
			need(p, "completed Figure 8 rounds", s.Fig8Rounds)
			need(p, "crashes", s.Crashes)
		case Calm:
			if s.Drops+s.Crashes+s.Partitions != 0 {
				t.Errorf("calm profile injected faults: %+v", s)
			}
		}
	}
}

// Same seed, same trace hash (SPEC M2 check b: 200 seeds run twice).
func TestDeterminism(t *testing.T) {
	var ps []Params
	for seed := uint64(1); seed <= 200; seed++ {
		ps = append(ps, Params{Seed: seed, Profile: Profiles[seed%uint64(len(Profiles))]})
	}
	a, b := runMany(ps), runMany(ps)
	hashes := map[uint64]bool{}
	for i := range ps {
		if a[i].TraceHash != b[i].TraceHash {
			t.Errorf("seed %d profile %s: trace hash differs between two runs (%x vs %x)", ps[i].Seed, ps[i].Profile, a[i].TraceHash, b[i].TraceHash)
		}
		hashes[a[i].TraceHash] = true
	}
	if len(hashes) < 190 { // different seeds must actually give different runs
		t.Errorf("only %d distinct trace hashes for 200 runs", len(hashes))
	}
}

// Past failures stay failures-to-never-happen again.
func TestRegressionSeeds(t *testing.T) {
	b, err := os.ReadFile(filepath.Join(repoRoot(), "testdata", "regress_seeds.json"))
	if err != nil {
		t.Fatal(err)
	}
	var list []struct {
		Test    string  `json:"test"`
		Seed    uint64  `json:"seed"`
		Profile Profile `json:"profile"`
		Nodes   int     `json:"nodes"`
		KV      bool    `json:"kv"`
		Sharded bool    `json:"sharded"`
		OwnKeys bool    `json:"own_keys"`
		Snap    int     `json:"snap_bytes"`
		Note    string  `json:"note"`
	}
	if err := json.Unmarshal(b, &list); err != nil {
		t.Fatal(err)
	}
	for _, e := range list {
		if e.Sharded {
			r := runShardedChecked(Params{Seed: e.Seed, Profile: e.Profile, SnapBytes: e.Snap, OwnKeys: e.OwnKeys})
			if r.Failure != nil || r.verdict != linz.Ok {
				t.Errorf("regression %s seed %d (%s): failure %v, verdict %s", e.Test, e.Seed, e.Note, r.Failure, r.verdict)
			}
			continue
		}
		if e.KV {
			r := runKV(Params{Seed: e.Seed, Profile: e.Profile, Nodes: e.Nodes, SnapBytes: e.Snap})
			if r.Failure != nil || r.verdict != linz.Ok {
				t.Errorf("regression %s seed %d (%s): failure %v, verdict %s", e.Test, e.Seed, e.Note, r.Failure, r.verdict)
			}
			continue
		}
		r := Run(Params{Seed: e.Seed, Profile: e.Profile, Nodes: e.Nodes})
		if r.Failure != nil {
			t.Errorf("regression %s seed %d (%s): %s", e.Test, e.Seed, e.Note, r.Failure)
		}
	}
	t.Logf("%d regression seeds", len(list))
}

// RAFTKV_REPLAY=<profile>:<seed> replays one run and prints its trace tail.
func TestReplay(t *testing.T) {
	v := os.Getenv("RAFTKV_REPLAY")
	if v == "" {
		t.Skip("set RAFTKV_REPLAY=<profile>:<seed>")
	}
	prof, seed, _ := strings.Cut(v, ":")
	n, err := strconv.ParseUint(seed, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	r := Run(Params{Seed: n, Profile: Profile(prof)})
	t.Logf("nodes=%d virtual=%dms trace-hash=%x stats=%+v", r.Nodes, r.VirtualMs, r.TraceHash, r.Stats)
	if r.Failure != nil {
		t.Fatalf("%s\n%s", r.Failure, r.Trace)
	}
}

// TestWriteSafetyCSV writes results/safety.csv from the shared sweep. It runs
// only when RAFTKV_WRITE_RESULTS=1 (scripts/run_tests_full.sh).
func TestWriteSafetyCSV(t *testing.T) {
	if os.Getenv("RAFTKV_WRITE_RESULTS") != "1" {
		t.Skip("set RAFTKV_WRITE_RESULTS=1 to write results/safety.csv")
	}
	type key struct {
		prof  Profile
		nodes int
	}
	type agg struct {
		runs    int
		fail    map[string]int
		st      Stats
		virtual int64
	}
	by := map[key]*agg{}
	for _, r := range sweep() {
		k := key{r.Params.Profile, r.Nodes}
		a := by[k]
		if a == nil {
			a = &agg{fail: map[string]int{}}
			by[k] = a
		}
		a.runs++
		if r.Failure != nil {
			a.fail[r.Failure.Class]++
		}
		a.virtual += r.VirtualMs
		s := &a.st
		s.Messages += r.Stats.Messages
		s.Drops += r.Stats.Drops
		s.Dups += r.Stats.Dups
		s.Crashes += r.Stats.Crashes
		s.PowerLosses += r.Stats.PowerLosses
		s.Partitions += r.Stats.Partitions
		s.Pauses += r.Stats.Pauses
		s.Elections += r.Stats.Elections
		s.LeaderTerms += r.Stats.LeaderTerms
		s.Commits += r.Stats.Commits
		s.Compactions += r.Stats.Compactions
		s.SnapsSent += r.Stats.SnapsSent
		s.SnapsInst += r.Stats.SnapsInst
		s.Completed += r.Stats.Completed
	}
	f, err := os.Create(filepath.Join(repoRoot(), "results", "safety.csv"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	w := csv.NewWriter(f)
	w.Write([]string{"test", "profile", "nodes", "seeds", "runs", "failures", "campaigns", "leader_terms", "commits", "messages", "drops", "dups",
		"crashes", "power_losses", "partitions", "pauses", "compactions", "snapshots_sent", "snapshots_installed", "virtual_seconds"})
	for _, st := range safetyTests {
		for _, p := range Profiles {
			for _, n := range []int{3, 5} {
				a := by[key{p, n}]
				if a == nil {
					continue
				}
				failures := 0
				for _, c := range st.classes {
					failures += a.fail[c]
				}
				w.Write([]string{st.name, string(p), strconv.Itoa(n), strconv.Itoa(seedCount()), strconv.Itoa(a.runs), strconv.Itoa(failures),
					strconv.Itoa(a.st.Elections), strconv.Itoa(a.st.LeaderTerms), strconv.Itoa(a.st.Commits), strconv.Itoa(a.st.Messages),
					strconv.Itoa(a.st.Drops), strconv.Itoa(a.st.Dups), strconv.Itoa(a.st.Crashes), strconv.Itoa(a.st.PowerLosses),
					strconv.Itoa(a.st.Partitions), strconv.Itoa(a.st.Pauses), strconv.Itoa(a.st.Compactions), strconv.Itoa(a.st.SnapsSent),
					strconv.Itoa(a.st.SnapsInst), strconv.FormatInt(a.virtual/1000, 10)})
			}
		}
	}
	w.Flush()
	if err := w.Error(); err != nil {
		t.Fatal(err)
	}
	t.Logf("wrote results/safety.csv from %d runs", len(sweep()))
}
