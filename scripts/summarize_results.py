"""Prints every number the README quotes, computed from the files under results/.

    PYTHONNOUSERSITE=1 python scripts/summarize_results.py [results_dir] > results/summary.txt

Each line is `key: value`; the README names this script and these keys.
"""
import json
import sys
from pathlib import Path

import pandas as pd

def numbers(d):
    """Every number the README quotes, as an ordered dict key -> value."""
    out = {}

    def p(k, v):
        out[k] = v


    # ---- Raft safety suite -----------------------------------------------------------------
    s = pd.read_csv(d / "safety.csv")
    for t, x in s.groupby("test"):
        p(f"safety.{t}.runs", int(x.runs.sum()))
        p(f"safety.{t}.failures", int(x.failures.sum()))
    x = s[s.test == "TestElectionSafety"]
    p("safety.seeds_per_profile", int(x.seeds.max()))
    p("safety.profiles", x.profile.nunique())
    p("safety.crashes_total", int(x.crashes.sum()))
    p("safety.power_losses_total", int(x.power_losses.sum()))
    p("safety.partitions_total", int(x.partitions.sum()))
    p("safety.compactions_total", int(x.compactions.sum()))
    p("safety.snapshots_installed_total", int(x.snapshots_installed.sum()))
    p("safety.messages_total", int(x.messages.sum()))
    p("safety.commits_total", int(x.commits.sum()))

    # ---- mutants -----------------------------------------------------------------------------
    m = pd.read_csv(d / "mutants.csv")
    p("mutants.total", len(m))
    p("mutants.detected", int(m.detected.sum()))
    for _, r in m.iterrows():
        p(f"mutant.{r.mutant}", f"{r.bug}; detected by {r.failure_class} ({r.detecting_test}) after {r.runs_until_detection} runs, first at seed {r.first_seed} profile {r.profile}")
        p(f"mutant.{r.mutant}.runs", int(r.runs_until_detection))
        p(f"mutant.{r.mutant}.seed", int(r.first_seed))

    # ---- linearizability -----------------------------------------------------------------------
    frames = []
    for f, kind in (("linearizability.csv", "sim"), ("sharded_linearizability.csv", "sharded-sim"),
                    ("real_linearizability.csv", "real"), ("sharded_real_linearizability.csv", "sharded-real")):
        t = pd.read_csv(d / f)
        p(f"lin.{kind}.histories", len(t))
        p(f"lin.{kind}.ok", int((t.result == "Ok").sum()))
        p(f"lin.{kind}.illegal", int((t.result == "Illegal").sum()))
        p(f"lin.{kind}.unknown", int((t.result == "Unknown").sum()))
        p(f"lin.{kind}.ops_total", int(t.ops.sum()))
        p(f"lin.{kind}.ops_median", int(t.ops.median()))
        p(f"lin.{kind}.checker_ms_median", round(t.checker_ms.median(), 2))
        p(f"lin.{kind}.checker_ms_max", round(t.checker_ms.max(), 1))
        frames.append(t)
    ok = sum(int((t.result == "Ok").sum()) for t in frames)
    p("lin.N_ok_total", ok)
    p("lin.N_sim_ok", int((frames[0].result == "Ok").sum() + (frames[1].result == "Ok").sum()))
    p("lin.N_real_ok", int((frames[2].result == "Ok").sum() + (frames[3].result == "Ok").sum()))
    sim = frames[0]
    p("lin.sim.nodes3", int((sim.nodes == 3).sum()))
    p("lin.sim.nodes5", int((sim.nodes == 5).sum()))
    p("lin.sim.snapshot4k_histories", int((sim.snapshot_threshold_bytes == 4096).sum()))
    p("lin.sim.retried_across_leader_change_histories", int((sim.retried_across_leader_change > 0).sum()))
    p("lin.sim.compactions_total_at_4k", int(sim[sim.snapshot_threshold_bytes == 4096].compactions.sum()))
    p("lin.sim.runs_with_suffix_kept_at_4k", int(((sim.snapshot_threshold_bytes == 4096) & (sim.snapshot_suffix_kept > 0)).sum()))
    sh = frames[1]
    p("lin.sharded.migrations_total", int(sh.migrations.sum()))
    p("lin.sharded.runs_with_migration", int((sh.migrations > 0).sum()))
    p("lin.sharded.configs_total", int(sh.configs.sum()))
    r = frames[2]
    p("lin.real.kills", int(r.kills.sum()))
    p("lin.real.leader_kills", int(r.leader_kills.sum()))
    p("lin.real.link_faults", int(r.link_faults.sum()))
    rs = frames[3]
    p("lin.sharded_real.kills", int(rs.kills.sum()))
    p("lin.sharded_real.link_faults", int(rs.link_faults.sum()))

    c = pd.read_csv(d / "snapshot_catchup.csv")
    p("catchup.seeds", int(c.seeds.sum()))
    p("catchup.installed", int(c.scenario_ran.sum()))

    if (d / "migration_noloss.csv").exists():
        mn = pd.read_csv(d / "migration_noloss.csv")
        p("migration.runs", int(mn.runs.iloc[0]))
        p("migration.failures", int(mn.failures.iloc[0]))
        p("migration.shard_installs", int(mn.shard_installs.iloc[0]))
    if (d / "wal_fuzz.txt").exists():
        import re
        m_ = re.search(r"execs: (\d+)", (d / "wal_fuzz.txt").read_text())
        p("wal_fuzz.execs", int(m_.group(1)))

    # ---- Maelstrom ----------------------------------------------------------------------------
    if (d / "maelstrom.csv").exists():
        m_ = pd.read_csv(d / "maelstrom.csv")
        p("maelstrom.runs", len(m_))
        p("maelstrom.valid", int((m_.valid.astype(str).str.lower() == "true").sum()))
        p("maelstrom.ok_ops_total", int(m_.ok_ops.sum()))
        p("maelstrom.info_ops_total", int(m_.info_ops.sum()))
        p("maelstrom.fail_ops_total", int(m_.fail_ops.sum()))

    # ---- E9 -------------------------------------------------------------------------------------
    if (d / "prevote_disruption.csv").exists():
        e = pd.read_csv(d / "prevote_disruption.csv")
        p("e9.runs", len(e))
        p("e9.victim_terms_climbed_median", float(e.victim_terms_climbed.median()))
        p("e9.runs_with_term_bump", int((e.term_bump_after_heal > 0).sum()))
        p("e9.runs_with_leader_change", int(e.leader_changed.sum()))
        p("e9.term_bump_median", float(e.term_bump_after_heal.median()))

    # ---- benchmarks -----------------------------------------------------------------------------
    if (d / "headline.json").exists():
        h = json.loads((d / "headline.json").read_text())
        for k, v in h.items():
            if k in ("conditions", "load_end"):
                continue
            if isinstance(v, dict):
                for kk, vv in v.items():
                    p(f"headline.{k}.{kk}", vv)
            else:
                p(f"headline.{k}", v)
        p("headline.load_end", " | ".join(h["load_end"]))
        p("headline.p99_spread_pct", round(100 * h["p99_relative_spread"]))
    if (d / "bench_summary.csv").exists():
        b = pd.read_csv(d / "bench_summary.csv")
        p("bench.rows", len(b))
        p("bench.errors_total", int(b.errors_total.sum()))
        p("bench.term_bumps_total", int(b.term_bumps_total.sum()))
        p("bench.load1_min", float(b.load1_min.min()))
        p("bench.load1_max", float(b.load1_max.max()))
        p("bench.reps", int(b.reps.max()))
        raw = pd.read_csv(d / "bench.csv")
        p("bench.runs", len(raw))
        p("bench.runs_with_errors", int((raw.errors > 0).sum()))
        p("bench.runs_with_term_bump", int((raw.term_bumps > 0).sum()))
        cl = b[(b["mode"] == "closed") & (b.value_bytes == 128)]
        for (n, mix, fs), x in cl.groupby(["nodes", "mix", "fsync"]):
            best = x.loc[x.thr_median.idxmax()]
            one = x[x.clients == 1].iloc[0]
            k = f"bench.{n}n.{mix}.{fs}"
            p(f"{k}.peak_ops_s", round(best.thr_median))
            p(f"{k}.peak_clients", int(best.clients))
            p(f"{k}.peak_p99_ms", round(best.p99_median, 1))
            p(f"{k}.c1_ops_s", round(one.thr_median))
            p(f"{k}.c1_p50_ms", round(one.p50_median, 1))
            p(f"{k}.c1_p99_ms", round(one.p99_median, 1))
        kb = b[(b["mode"] == "closed") & (b.value_bytes == 1024)]
        for (n, fs), x in kb.groupby(["nodes", "fsync"]):
            p(f"bench.{n}n.write1k.{fs}.ops_s", round(x.thr_median.iloc[0]))
            p(f"bench.{n}n.write1k.{fs}.p99_ms", round(x.p99_median.iloc[0], 1))
        for _, r in b[(b["mode"] == "open") & (b.nodes == 5)].iterrows():
            peak5 = cl[(cl.nodes == 5) & (cl.mix == "write") & (cl.fsync == r.fsync)].thr_median.max()
            pct = round(100 * r.target_rate / peak5)
            k = f"bench.open5.{r.fsync}.p{pct}"
            p(f"{k}.offered", round(r.target_rate))
            p(f"{k}.ops_s", round(r.thr_median))
            p(f"{k}.p50_ms", round(r.p50_median, 1))
            p(f"{k}.p99_ms", round(r.p99_median, 1))
            p(f"{k}.p99_min", round(r.p99_min, 1))
            p(f"{k}.p99_max", round(r.p99_max, 1))
            p(f"{k}.term_bumps", int(r.term_bumps_total))
    if (d / "fsync_probe.txt").exists():
        import re
        meds, p99s = [], []
        for line in (d / "fsync_probe.txt").read_text().splitlines():
            m = re.search(r"median ([\d.]+) ms, p99 ([\d.]+) ms", line)
            if m:
                meds.append(float(m.group(1)))
                p99s.append(float(m.group(2)))
        p("fsync.probes", len(meds))
        p("fsync.median_ms_min", min(meds))
        p("fsync.median_ms_max", max(meds))
        p("fsync.p99_ms_min", min(p99s))
        p("fsync.p99_ms_max", max(p99s))
    if (d / "system.txt").exists():
        for line in (d / "system.txt").read_text().splitlines():
            if line.startswith("cpu: "):
                p("system.cpu", line[5:])
            if line.startswith("kernel: "):
                p("system.kernel", line[8:])
            if line.startswith("go: "):
                p("system.go", line[4:].replace("go version ", ""))
    if (d / "failover_summary.csv").exists():
        f = pd.read_csv(d / "failover_summary.csv")
        p("failover.kills_total", int(f[f.load == "all"].kills.sum()))
        for _, r in f.iterrows():
            k = f"failover.{r.nodes}n.{r.election_ticks}.{r.load}"
            p(f"{k}.median_ms", round(r.median_ms))
            p(f"{k}.max_ms", round(r.max_ms))
        fo = pd.read_csv(d / "failover.csv")
        one, many = fo[fo.term_bumps == 1], fo[fo.term_bumps >= 2]
        p("failover.one_election.runs", len(one))
        p("failover.one_election.median_ms", round(one.failover_ms.median()))
        p("failover.more_elections.runs", len(many))
        p("failover.more_elections.median_ms", round(many.failover_ms.median()))
        slow = fo[fo.failover_ms > 800]
        p("failover.over_800.runs", len(slow))
        p("failover.over_800.multi", int((slow.term_bumps >= 2).sum()))

    # ---- replay of seed 264 with and without the fix; M3 against the random profiles ---------------
    if (d / "failure_story_seed264.txt").exists():
        import re
        t = (d / "failure_story_seed264.txt").read_text()
        st = re.findall(r"Events:(\d+) Messages:(\d+).*?KVOps:(\d+)", t)
        if len(st) == 2:
            p("story.after.events", int(st[0][0]))
            p("story.after.messages", int(st[0][1]))
            p("story.after.ops", int(st[0][2]))
            p("story.before.events", int(st[1][0]))
            p("story.before.messages", int(st[1][1]))
            p("story.before.ops", int(st[1][2]))
        m_ = re.search(r"Liveness at t=([\d.]+)s", t)
        if m_:
            p("story.before.virtual_seconds", float(m_.group(1)))
    if (d / "mutant_m3_random_only.txt").exists():
        t = (d / "mutant_m3_random_only.txt").read_text()
        p("m3.random.survived", "survived 500 seeds x 5 profiles" in t)

    # ---- real-process runs against mutant M9 ---------------------------------------------------
    if (d / "real_mutant_m9.csv").exists():
        r_ = pd.read_csv(d / "real_mutant_m9.csv")
        p("real_m9.runs", len(r_))
        p("real_m9.illegal", int((r_.result == "Illegal").sum()))
        ill = [i + 1 for i, x in enumerate(r_.result) if x == "Illegal"]
        p("real_m9.first_illegal_run", ill[0] if ill else "none")
    return out


if __name__ == "__main__":
    for k, v in numbers(Path(sys.argv[1] if len(sys.argv) > 1 else "results")).items():
        print(f"{k}: {v}")
