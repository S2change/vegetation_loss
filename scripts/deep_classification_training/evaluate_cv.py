"""
evaluate_cv.py — scores the cross-validation sweep (sweeps/make_cv_grid.py).

Runs are found in checkpoints_effb2/ by name: <prefix><config>_f<fold>_s<seed>.
For every configuration, and for both the best and the last checkpoint:

  oof        out-of-fold: each fold model predicts the chips of its own fold, and
             the predictions of the K folds of one seed are scored together
             (all pooled training + validation chips). With the last checkpoint
             this is an unbiased CV estimate; with the best checkpoint it is
             optimistic, since that epoch was chosen on the same chips.
  member     testing_data, each model alone (mean ± sd over the K × seeds models)
  ens_seed   testing_data, the mean softmax of the K fold models of one seed
  ens_all    testing_data, the mean softmax of all K × seeds models

plus, from the training histories, the mean validation score per epoch over
all folds and seeds: its value at the last epoch, its maximum and the epoch of
that maximum (a choice of the number of epochs that uses all pooled chips).
The current model (checkpoints_effb2/best_model.pth) is scored on testing_data
as the reference.

Class decision and post-processing: the settings in configs.py. Scores are
computed from the confusion matrix of all chips together, as in training.

Writes RESULTS_DIR/<YYYYmmdd_HHMMSS>[_job<id>]_cveval.csv (one row per score)
and _cveval.json (the same plus the epoch curves), and prints a summary.

Usage:
    python evaluate_cv.py
    python evaluate_cv.py --configs "unet_b2*"        # only these configurations
"""

import argparse
import csv
import fnmatch
import glob
import json
import os
import re
import time
from collections import defaultdict
from datetime import datetime
from statistics import mean, stdev

import numpy as np
import torch
from torch.utils.data import DataLoader

import configs as C
import run_log
from dataset import ChangeDetectionDataset, cv_datasets
from predict import load_model
from sweep_postprocess import CUTS_ID, _init, _row, _score

COMBO = (C.CUTS_THRESHOLD, C.FIRES_THRESHOLD, C.CLOSING_RADIUS_PARAMS[CUTS_ID], C.MIN_PATCH_SIZE)
KINDS = ("best", "last")
METRIC_COLS = ["Cuts_fbeta", "Cuts_precision", "Cuts_recall", "Cuts_f1",
               "Fires_precision", "Fires_recall", "Fires_f1"]


def find_runs(prefix, pattern):
    """{config: {(fold, seed): run folder}} of the CV runs in checkpoints_effb2/."""
    root = os.path.join(C.working_dir, "checkpoints_effb2")
    name_re = re.compile(rf"^{re.escape(prefix)}(.+)_f(\d+)_s(\d+)$")
    runs = defaultdict(dict)
    for name in sorted(os.listdir(root)):
        m = name_re.match(name)
        if m and fnmatch.fnmatch(m.group(1), pattern):
            runs[m.group(1)][(int(m.group(2)), int(m.group(3)))] = os.path.join(root, name)
    return runs


def predict_probs(model, dataset, device):
    """(N, C, H, W) float16 softmax and (N, H, W) uint8 labels of a dataset."""
    loader = DataLoader(dataset, batch_size=C.BATCH_SIZE, shuffle=False, num_workers=4)
    probs, labels = [], []
    with torch.no_grad():
        for x, lb in loader:
            probs.append(torch.softmax(model(x.to(device)), dim=1).half().cpu().numpy())
            labels.append(lb.numpy().astype(np.uint8))
    return np.concatenate(probs), np.concatenate(labels)


def confusion(probs, labels):
    _init(probs, labels)
    return _score(COMBO)[1]


def scores(cm):
    return _row(COMBO, cm)


def history_curve(run_dirs):
    """Mean validation score per epoch over the runs (latest train file per run)."""
    per_run = []
    for path in run_dirs:
        name = os.path.basename(path)
        files = sorted(glob.glob(os.path.join(C.RESULTS_DIR, f"*_{name}_train.json")))
        if not files:
            continue
        with open(files[-1]) as f:
            hist = json.load(f)["history"]
        per_run.append([h["val_score"] for h in hist])
    if not per_run:
        return None
    n = min(len(h) for h in per_run)          # unfinished runs shorten the curve
    curve = [mean(h[e] for h in per_run) for e in range(n)]
    best = int(np.argmax(curve))
    return {"runs": len(per_run), "epochs": n,
            "last_epoch_score": round(curve[-1], 4),
            "best_epoch": best + 1, "best_epoch_score": round(curve[best], 4),
            "mean_of_run_best": round(mean(max(h[:n]) for h in per_run), 4),
            "curve": [round(v, 4) for v in curve]}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--prefix", default="cv_")
    ap.add_argument("--configs", default="*", help="glob for the configuration names")
    args = ap.parse_args()

    started = datetime.now()
    t0 = time.time()
    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    runs = find_runs(args.prefix, args.configs)
    if not runs:
        raise SystemExit(f"No runs named {args.prefix}<config>_f<fold>_s<seed> in checkpoints_effb2/")

    test_ds = ChangeDetectionDataset(C.TEST_PATH_A, C.TEST_PATH_B, C.TEST_PATH_LB, augment=False)
    k = json.load(open(C.CV_FOLDS_FILE))["k"]
    fold_ds = {f: cv_datasets(f)[1] for f in range(k)}
    test_labels = None
    rows, curves = [], {}

    def add(config, kind, evaluation, seed, members, cm):
        rows.append({"config": config, "checkpoint": kind, "evaluation": evaluation,
                     "seed": seed, "members": members, **scores(cm)})

    # reference: the current model on testing_data
    ref = os.path.join(C.working_dir, "checkpoints_effb2", "best_model.pth")
    if os.path.isfile(ref):
        probs, test_labels = predict_probs(load_model(ref, device), test_ds, device)
        add("current", "best", "member", "", 1, confusion(probs, test_labels))

    for config, members in sorted(runs.items()):
        seeds = sorted({s for _, s in members})
        curves[config] = history_curve(members.values())
        for kind in KINDS:
            ens_all, n_all = None, 0
            for seed in seeds:
                oof_cm, ens_seed, n_seed, folds_done = 0, None, 0, []
                for fold in range(k):
                    path = members.get((fold, seed))
                    ckpt = path and os.path.join(path, f"{kind}_model.pth")
                    if not ckpt or not os.path.isfile(ckpt):
                        continue
                    model = load_model(ckpt, device)
                    p, lb = predict_probs(model, fold_ds[fold], device)
                    oof_cm = oof_cm + confusion(p, lb)
                    p, test_labels = predict_probs(model, test_ds, device)
                    add(config, kind, "member", seed, 1, confusion(p, test_labels))
                    p = p.astype(np.float32)
                    ens_seed = p if ens_seed is None else ens_seed + p
                    ens_all = p.copy() if ens_all is None else ens_all + p
                    n_seed += 1
                    n_all += 1
                    folds_done.append(fold)
                if not folds_done:
                    continue
                # out-of-fold scores only for a complete set of folds
                if len(folds_done) == k:
                    add(config, kind, "oof", seed, k, oof_cm)
                add(config, kind, "ens_seed", seed, n_seed, confusion(ens_seed / n_seed, test_labels))
            if n_all:
                add(config, kind, "ens_all", "", n_all, confusion(ens_all / n_all, test_labels))
            print(f"{time.time() - t0:6.0f} s  {config} {kind}: {n_all} models", flush=True)

    out = run_log.results_path(started, "cveval")
    with open(out.with_suffix(".csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    run_log.write_json(out, {
        "run": {**run_log.run_info(started, device), "elapsed_s": round(time.time() - t0, 1)},
        "folds_file": run_log.checkpoint_info(C.CV_FOLDS_FILE),
        "post_processing": dict(zip(("cuts_threshold", "fires_threshold",
                                     "cuts_closing_radius", "min_patch_size"), COMBO)),
        "score": {"class": C.VAL_SCORE_CLASS, "beta": C.VAL_SCORE_BETA},
        "epoch_curves": curves,
        "rows": rows,
        "config": run_log.config_snapshot(),
    })

    # ── Summary ───────────────────────────────────────────────────────────────
    def ms(values):
        if not values:
            return "      -      "
        sd = stdev(values) if len(values) > 1 else 0.0
        return f"{mean(values):.3f}±{sd:.3f}"

    def pick(config, kind, evaluation, col):
        return [r[col] for r in rows if r["config"] == config and r["checkpoint"] == kind
                and r["evaluation"] == evaluation]

    print(f"\nCuts F{C.VAL_SCORE_BETA:g} (mean ± sd over seeds; member: over all models)")
    print(f"{'config':18s} {'ckpt':4s} | {'OOF (CV)':^13s} | {'test member':^13s} "
          f"{'test ens/seed':^13s} {'test ens all':^12s} | {'test F1 ens all':^15s}")
    for config in ["current"] + sorted(runs):
        for kind in (("best",) if config == "current" else KINDS):
            ens_all = pick(config, kind, "ens_all", "Cuts_fbeta")
            ens_f1 = pick(config, kind, "ens_all", "Cuts_f1")
            print(f"{config:18s} {kind:4s} | {ms(pick(config, kind, 'oof', 'Cuts_fbeta'))} | "
                  f"{ms(pick(config, kind, 'member', 'Cuts_fbeta'))} "
                  f"{ms(pick(config, kind, 'ens_seed', 'Cuts_fbeta'))} "
                  f"{(f'{ens_all[0]:.3f}' if ens_all else '-'):^12s} | "
                  f"{(f'{ens_f1[0]:.3f}' if ens_f1 else '-'):^15s}")
    print(f"\nValidation score per epoch, mean over folds and seeds (from the training histories):")
    print(f"{'config':18s} {'runs':>4s} {'epochs':>6s}  {'last':>6s}  {'max':>6s} {'at':>4s}  "
          f"{'mean run best (biased)':>22s}")
    for config, c in sorted(curves.items()):
        if c:
            print(f"{config:18s} {c['runs']:4d} {c['epochs']:6d}  {c['last_epoch_score']:.3f}  "
                  f"{c['best_epoch_score']:.3f} {c['best_epoch']:4d}  {c['mean_of_run_best']:22.3f}")
    print(f"\nResults: {out}  (+ .csv)   {time.time() - t0:.0f} s")


if __name__ == "__main__":
    main()
