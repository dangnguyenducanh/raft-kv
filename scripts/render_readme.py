"""Fills docs/README.tmpl.md with the numbers in results/ and writes README.md.

    PYTHONNOUSERSITE=1 ~/miniconda3/envs/swecy/bin/python scripts/render_readme.py

A placeholder `@@key@@` is replaced by the value of `key` in scripts/summarize_results.py
(the same keys are in results/summary.txt); `@@file:results/x.md@@` pastes a generated table;
`@@mutants_table@@` is built from results/mutants.csv. A key that does not exist is an error,
so a number can never be typed into the README by hand without a file behind it.
"""
import re
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).parent))
from summarize_results import numbers  # noqa: E402

root = Path(__file__).resolve().parent.parent
res = root / "results"
nums = numbers(res)
(res / "summary.txt").write_text("".join(f"{k}: {v}\n" for k, v in nums.items()))


def fmt(v):
    if isinstance(v, bool):
        return str(v).lower()
    if isinstance(v, int):
        return f"{v:,}"
    if isinstance(v, float):
        return f"{v:,.1f}" if abs(v) < 1000 else f"{v:,.0f}"
    return str(v)


def mutants_table():
    m = pd.read_csv(res / "mutants.csv")
    rows = []
    for _, r in m.iterrows():
        rows.append(f"| {r.mutant} | {r.bug} | {r.failure_class} (`{r.detecting_test}`) | {r.runs_until_detection} (first at seed {r.first_seed}, profile {r.profile}) |")
    return "\n".join(rows)


def sub(match):
    key = match.group(1)
    if key == "mutants_table":
        return mutants_table()
    if key.startswith("file:"):
        return (root / key[5:]).read_text().strip()
    if key not in nums:
        sys.exit(f"README placeholder @@{key}@@ has no value in results/")
    return fmt(nums[key])


text = (root / "docs" / "README.tmpl.md").read_text()
out = re.sub(r"@@([A-Za-z0-9_.:/\-]+)@@", sub, text)
(root / "README.md").write_text(out)
print("README.md written,", len(out.splitlines()), "lines")
