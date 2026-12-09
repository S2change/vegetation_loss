"""
compare_checkpoints.py

Scores several checkpoints on validation_data and testing_data with the same
class decision and post-processing, so models from different runs can be
compared on chips none of them was selected on (testing_data).

Each checkpoint is scored with two settings:
    configs   the class decision and post-processing in configs.py
    tuned     CUTS_THRESHOLD 0.8, Cuts closing radius 1, MIN_PATCH_SIZE 100
              (the best setting of the post-processing sweep of the current model)

Checkpoints: CHECKPOINT_DIR/best_model.pth (the unnamed, current model) and
best_model.pth / last_model.pth of every named run in checkpoints_effb2/, except
the cross-validation runs (cv_*), which were trained on part of validation_data
and are scored by evaluate_cv.py.

Writes RESULTS_DIR/<YYYYmmdd_HHMMSS>[_job<id>]_compare.csv and prints a table
sorted by Cuts F1 on testing_data.

Usage:
    python compare_checkpoints.py
    python compare_checkpoints.py --runs "tv0.4-0.6*"      # only matching named runs
"""

import argparse
import csv
import fnmatch
import os
import time
from datetime import datetime

import torch

import configs as C
import run_log
from sweep_postprocess import CUTS_ID, _init, _predict_probs, _row, _score

SETTINGS = {
    "configs": (C.CUTS_THRESHOLD, C.FIRES_THRESHOLD, C.CLOSING_RADIUS_PARAMS[CUTS_ID],
                C.MIN_PATCH_SIZE),
    "tuned":   (0.8, C.FIRES_THRESHOLD, 1, 100),
}


def checkpoints(pattern):
    root = os.path.join(C.working_dir, "checkpoints_effb2")
    out = [("current", "best", os.path.join(root, "best_model.pth"))]
    for run in sorted(os.listdir(root)):
        if not os.path.isdir(os.path.join(root, run)) or not fnmatch.fnmatch(run, pattern):
            continue
        if run.startswith("cv_") and not pattern.startswith("cv_"):
            continue   # cross-validation runs were trained on validation_data: see evaluate_cv.py
        for kind in ("best", "last"):
            path = os.path.join(root, run, f"{kind}_model.pth")
            if os.path.isfile(path):
                out.append((run, kind, path))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", default="*", help="glob for the named runs (default all)")
    args = ap.parse_args()

    started = datetime.now()
    t0 = time.time()
    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    rows = []
    for run, kind, path in checkpoints(args.runs):
        for split in ("val", "test"):
            probs, labels = _predict_probs(path, split, device)
            _init(probs, labels)
            for setting, combo in SETTINGS.items():
                _, cm = _score(combo)
                r = _row(combo, cm)
                rows.append({"run": run, "checkpoint": kind, "split": split,
                             "setting": setting, **r})
        print(f"{time.time() - t0:6.0f} s  {run} {kind}", flush=True)

    out = run_log.results_path(started, "compare").with_suffix(".csv")
    out.parent.mkdir(parents=True, exist_ok=True)
    with open(out, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)

    # One line per checkpoint and setting: validation and test side by side
    by = {(r["run"], r["checkpoint"], r["setting"], r["split"]): r for r in rows}
    keys = sorted({k[:3] for k in by}, key=lambda k: -by[k + ("test",)]["Cuts_f1"])
    print(f"\n{'run':34s} {'ckpt':4s} {'setting':7s} | {'validation':^29s} | {'test':^29s}")
    print(f"{'':48s} | CutsP  CutsR  CutsF1 FireF1 | CutsP  CutsR  CutsF1 FireF1")
    for k in keys:
        cells = []
        for split in ("val", "test"):
            r = by[k + (split,)]
            cells.append(f"{r['Cuts_precision']:.3f}  {r['Cuts_recall']:.3f}  "
                         f"{r['Cuts_f1']:.3f}  {r['Fires_f1']:.3f}")
        print(f"{k[0]:34s} {k[1]:4s} {k[2]:7s} | {cells[0]} | {cells[1]}")
    print(f"\nResults: {out}   {time.time() - t0:.0f} s")


if __name__ == "__main__":
    main()
