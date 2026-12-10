"""Summaries and plots from results/bench.csv and results/failover.csv.

    PYTHONNOUSERSITE=1 ~/miniconda3/envs/swecy/bin/python scripts/make_plots.py [results_dir]

Writes bench_summary.csv, failover_summary.csv, headline.json, throughput_latency.png and
failover.png into the same directory.
"""
import json
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

d = Path(sys.argv[1] if len(sys.argv) > 1 else "results")
bench = pd.read_csv(d / "bench.csv")
keys = ["mode", "nodes", "mix", "fsync", "value_bytes", "clients", "target_rate", "headline"]

# ---- bench summary: median and min-max over the repetitions -------------------------
g = bench.groupby(keys)
summ = g.agg(
    reps=("rep", "nunique"),
    ops_median=("ops", "median"),
    errors_total=("errors", "sum"),
    thr_median=("throughput_ops_s", "median"), thr_min=("throughput_ops_s", "min"), thr_max=("throughput_ops_s", "max"),
    p50_median=("p50_ms", "median"), p50_min=("p50_ms", "min"), p50_max=("p50_ms", "max"),
    p99_median=("p99_ms", "median"), p99_min=("p99_ms", "min"), p99_max=("p99_ms", "max"),
    p999_median=("p999_ms", "median"),
    term_bumps_total=("term_bumps", "sum"),
    compactions_median=("compactions", "median"),
    load1_min=("load_end", lambda s: min(float(x.split()[0].replace(",", ".")) for x in s)),
    load1_max=("load_end", lambda s: max(float(x.split()[0].replace(",", ".")) for x in s)),
).reset_index()
summ.round(3).to_csv(d / "bench_summary.csv", index=False)

# ---- markdown tables ---------------------------------------------------------------------
def fmt_row(r):
    mix = {"write": "write-heavy (90% Put)", "read": "read-heavy (90% Get)"}[r.mix]
    if r["mode"] == "open":
        clients = f"open loop, {r.target_rate:.0f} ops/s offered"
    else:
        clients = f"{int(r.clients)}"
    return (f"| {r.nodes} | {mix} | {r.fsync} | {int(r.value_bytes)} B | {clients} | "
            f"{r.thr_median:.0f} ({r.thr_min:.0f}-{r.thr_max:.0f}) | {r.p50_median:.1f} | {r.p99_median:.1f} ({r.p99_min:.1f}-{r.p99_max:.1f}) | "
            f"{r.p999_median:.1f} | {int(r.reps)} | {r.load1_min:.0f}-{r.load1_max:.0f} |")


HDR = ("| nodes | mix | fsync | value | clients | throughput ops/s, median (min-max) | p50 ms | p99 ms, median (min-max) | p99.9 ms | reps | host load (1 min) |\n"
       "|---|---|---|---|---|---|---|---|---|---|---|")
order = summ.sort_values(["mode", "mix", "nodes", "fsync", "value_bytes", "clients"], ascending=[True, False, True, False, True, True])
(d / "bench_table.md").write_text(HDR + "\n" + "\n".join(fmt_row(r) for _, r in order.iterrows()) + "\n")
cl = summ[(summ["mode"] == "closed") & (summ.value_bytes == 128)]
pick = []
for (n, m, f), x in cl.groupby(["nodes", "mix", "fsync"]):
    best = x.loc[x.thr_median.idxmax()]
    pick.append(x[x.clients == 1].iloc[0])
    pick.append(best)
cond = pd.DataFrame(pick).sort_values(["mix", "nodes", "fsync", "clients"], ascending=[False, True, False, True])
rows = [fmt_row(r) for _, r in cond.iterrows()]
rows += [fmt_row(r) for _, r in summ[summ["mode"] == "open"].sort_values(["nodes", "target_rate"], ascending=[False, True]).iterrows()]
(d / "bench_table_short.md").write_text(HDR + "\n" + "\n".join(rows) + "\n")

# ---- headline: open loop, 5 nodes, fsync sync, write-heavy -----------------------------
hl = bench[bench.headline == 1]
if len(hl):
    out = {
        "conditions": "5 replica processes, fsync=sync, 128 B values, 10000 keys, 90% Put / 10% Get, open loop at 70% of the closed-loop peak, localhost gRPC",
        "reps": int(len(hl)),
        "target_rate_ops_s": float(hl.target_rate.median()),
        "throughput_ops_s": {"median": float(hl.throughput_ops_s.median()), "min": float(hl.throughput_ops_s.min()), "max": float(hl.throughput_ops_s.max())},
        "p99_ms": {"median": float(hl.p99_ms.median()), "min": float(hl.p99_ms.min()), "max": float(hl.p99_ms.max())},
        "p50_ms": {"median": float(hl.p50_ms.median()), "min": float(hl.p50_ms.min()), "max": float(hl.p50_ms.max())},
        "p99_relative_spread": float((hl.p99_ms.max() - hl.p99_ms.min()) / hl.p99_ms.median()),
        "errors": int(hl.errors.sum()),
        "term_bumps": int(hl.term_bumps.sum()),
        "load_end": list(hl.load_end),
    }
    (d / "headline.json").write_text(json.dumps(out, indent=2) + "\n")

# ---- key plot --------------------------------------------------------------------------
BLUE, ORANGE = "#0072B2", "#E69F00"
fig, axes = plt.subplots(1, 2, figsize=(12, 4.6), sharey=True)
closed = summ[(summ["mode"] == "closed") & (summ.value_bytes == 128)]
for ax, mix, title in ((axes[0], "write", "write-heavy (90% Put)"), (axes[1], "read", "read-heavy (90% Get)")):
    for nodes, color in ((3, BLUE), (5, ORANGE)):
        for fsync, ls, mk in (("sync", "-", "o"), ("none", "--", "s")):
            s = closed[(closed.mix == mix) & (closed.nodes == nodes) & (closed.fsync == fsync)].sort_values("clients")
            if s.empty:
                continue
            ax.errorbar(s.thr_median, s.p99_median,
                        xerr=[s.thr_median - s.thr_min, s.thr_max - s.thr_median],
                        yerr=[s.p99_median - s.p99_min, s.p99_max - s.p99_median],
                        color=color, ls=ls, marker=mk, ms=5, lw=1.4, capsize=2, elinewidth=0.8, alpha=0.9,
                        label=f"{nodes} nodes, fsync={fsync}")
            for _, r in s.iterrows():
                if fsync == "sync" and nodes == 5:
                    ax.annotate(int(r.clients), (r.thr_median, r.p99_median), textcoords="offset points", xytext=(4, 4), fontsize=7, color=color)
    if mix == "write":
        o = summ[(summ["mode"] == "open") & (summ.nodes == 5)]
        for _, r in o.iterrows():
            hl_ = r.headline == 1
            nosync = r.fsync == "none"
            peak_ = closed[(closed.mix == "write") & (closed.nodes == 5) & (closed.fsync == r.fsync)].thr_median.max()
            col = "#D55E00" if hl_ else ("#009E73" if nosync else "#CC79A7")
            ax.errorbar([r.thr_median], [r.p99_median], xerr=[[r.thr_median - r.thr_min], [r.thr_max - r.thr_median]],
                        yerr=[[r.p99_median - r.p99_min], [r.p99_max - r.p99_median]], color=col,
                        marker="*" if hl_ else "D", ms=14 if hl_ else 6, ls="none", capsize=3, zorder=5,
                        label=("headline: 5 nodes, sync, open loop at 70% of peak" if hl_ else
                               (f"open loop, 5 nodes, fsync={r.fsync}, {r.target_rate / peak_:.0%} of its peak")))

    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xlabel("achieved throughput (ops/s)")
    ax.set_title(title)
    ax.grid(True, which="both", alpha=0.25)
axes[0].set_ylabel("p99 latency (ms, log)")
h, l = axes[0].get_legend_handles_labels()
fig.legend(h, l, loc="lower center", ncol=3, fontsize=7, frameon=False)
nreps = int(summ.reps.max())
fig.suptitle(f"raft-kv, 128 B values; lines = closed loop (numbers on the 5-node sync curve = client concurrency), diamonds and star = open loop; bars = min-max of {nreps} repetitions\n"
             "shared 24-core host, replicas on 2 pinned cores, load generator on 1; host load average 30-80", fontsize=9)
fig.tight_layout(rect=[0, 0.14, 1, 0.95])
fig.savefig(d / "throughput_latency.png", dpi=140)
plt.close(fig)

# ---- failover --------------------------------------------------------------------------
fo = pd.read_csv(d / "failover.csv")
rows = []
for (n, t), s in fo.groupby(["nodes", "election_ticks"]):
    for name, x in (("all", s), *s.groupby("load")):
        v = x.failover_ms
        rows.append({"nodes": n, "election_ticks": t, "load": name, "kills": len(v), "median_ms": v.median(), "min_ms": v.min(),
                     "max_ms": v.max(), "p95_ms": v.quantile(0.95), "mean_ms": v.mean()})
fsum = pd.DataFrame(rows).round(1)
fsum.to_csv(d / "failover_summary.csv", index=False)
lab_ = {"30-60": "300-600 ms", "15-30": "150-300 ms"}
md = ["| nodes | election timeout | load | kills | median ms | min | max | p95 |", "|---|---|---|---|---|---|---|---|"]
for _, r in fsum.iterrows():
    md.append(f"| {r.nodes} | {lab_.get(r.election_ticks, r.election_ticks)} | {r.load} | {r.kills} | {r.median_ms:.0f} | {r.min_ms:.0f} | {r.max_ms:.0f} | {r.p95_ms:.0f} |")
(d / "failover_table.md").write_text("\n".join(md) + "\n")

fig, ax = plt.subplots(figsize=(8, 4.2))
cfgs = sorted(fo.groupby(["nodes", "election_ticks"]).groups.keys(), key=lambda k: (k[0], -int(k[1].split("-")[0])))
data = [fo[(fo.nodes == n) & (fo.election_ticks == t)].failover_ms.values for n, t in cfgs]
pos = range(1, len(cfgs) + 1)
vp = ax.violinplot(data, positions=list(pos), showmedians=True, showextrema=True)
for b in vp["bodies"]:
    b.set_facecolor(BLUE)
    b.set_alpha(0.35)
for p, (n, t) in zip(pos, cfgs):
    v = fo[(fo.nodes == n) & (fo.election_ticks == t)]
    ax.scatter([p] * len(v), v.failover_ms, s=10, color=[("#D55E00" if l == "loaded" else "#009E73") for l in v.load], zorder=3)
ax.set_xticks(list(pos))
lab = {"30-60": "300-600 ms", "15-30": "150-300 ms"}
ax.set_xticklabels([f"{n} nodes\nelection timeout {lab.get(t, t)}" for n, t in cfgs], fontsize=8)
ax.set_ylabel("kill -9 of leader to first committed write (ms)")
ax.scatter([], [], color="#009E73", s=10, label="quiescent")
ax.scatter([], [], color="#D55E00", s=10, label="16 writers running")
ax.legend(fontsize=8)
ax.grid(True, axis="y", alpha=0.25)
ax.set_title("leader failover, real processes, fsync=sync (each dot = one kill)", fontsize=9)
fig.tight_layout()
fig.savefig(d / "failover.png", dpi=140)
print("wrote summaries and plots in", d)
