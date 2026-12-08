"""
summarise_runs.py — compare the named training runs of a sweep.

Reads the *_train.json results files in RESULTS_DIR that have a run name (the
latest file per name), and prints the validation metrics of each run's best
epoch, then the mean and standard deviation over seeds for each configuration
(run name without the trailing _s<seed>), best mean score first.
Writes the per-run table to RESULTS_DIR/runs_summary.csv.

Usage:
    python summarise_runs.py
    python summarise_runs.py --match cw2        # only runs whose name contains "cw2"
"""

import argparse
import csv
import json
import re
from pathlib import Path
from statistics import mean, stdev

import configs as C

COLS = [("Cuts", "precision"), ("Cuts", "recall"), ("Cuts", "f1"),
        ("Fires", "precision"), ("Fires", "recall"), ("Fires", "f1")]


def load_runs(results_dir, match):
    runs = {}
    for path in sorted(Path(results_dir).glob("*_train.json")):   # sorted by time: latest wins
        try:
            res = json.loads(path.read_text())
        except (OSError, json.JSONDecodeError):
            continue
        name = res["run"].get("run_name")
        if not name or (match and match not in name):
            continue
        best = res["summary"].get("best_val_metrics") or {}
        row = {"run": name, "config": re.sub(r"_s\d+$", "", name),
               "status": res["run"].get("status"),
               "epochs": res["summary"].get("epochs_run"),
               "best_epoch": res["summary"].get("best_epoch"),
               "score": res["summary"].get("best_val_score"),
               "file": path.name}
        for cls, m in COLS:
            row[f"{cls}_{m}"] = best.get(cls, {}).get(m)
        runs[name] = row
    return list(runs.values())


def fmt(values):
    values = [v for v in values if v is not None]
    if not values:
        return "    -     "
    sd = stdev(values) if len(values) > 1 else 0.0
    return f"{mean(values):.3f}±{sd:.3f}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--results-dir", default=C.RESULTS_DIR)
    ap.add_argument("--match", default=None)
    args = ap.parse_args()

    rows = load_runs(args.results_dir, args.match)
    if not rows:
        print(f"No named training runs in {args.results_dir}")
        return

    head = "  ".join(f"{c[:4]}.{m[:4]:<4}" for c, m in COLS)
    print(f"Runs (best epoch, validation; score = Cuts F{C.VAL_SCORE_BETA:g}):")
    print(f"  {'run':<32} {'status':<13} {'ep':>3} {'best':>4}  score  {head}")
    for r in sorted(rows, key=lambda r: r["run"]):
        vals = "  ".join(f"{r[f'{c}_{m}']:.3f}    " if r[f'{c}_{m}'] is not None else "    -    "
                         for c, m in COLS)
        score = f"{r['score']:.3f}" if r["score"] is not None else "  -  "
        print(f"  {r['run']:<32} {str(r['status']):<13} {r['epochs'] or 0:>3} "
              f"{r['best_epoch'] or '-':>4}  {score}  {vals}")

    groups = {}
    for r in rows:
        groups.setdefault(r["config"], []).append(r)
    order = sorted(groups, key=lambda g: -mean([r["score"] for r in groups[g]
                                               if r["score"] is not None] or [-1]))
    print("\nConfigurations (mean±sd over seeds), best mean score first:")
    print(f"  {'configuration':<28} {'n':>2}  {'score':<11}  "
          + "  ".join(f"{c[:4]}.{m[:4]:<6}" for c, m in COLS))
    for g in order:
        rs = groups[g]
        print(f"  {g:<28} {len(rs):>2}  {fmt([r['score'] for r in rs]):<11}  "
              + "  ".join(f"{fmt([r[f'{c}_{m}'] for r in rs]):<11}" for c, m in COLS))

    out = Path(args.results_dir) / "runs_summary.csv"
    with open(out, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(sorted(rows, key=lambda r: r["run"]))
    print(f"\nTable: {out}")


if __name__ == "__main__":
    main()
