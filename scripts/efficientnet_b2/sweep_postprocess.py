"""
sweep_postprocess.py

Grid search of the class-decision and post-processing settings for a trained
model, without retraining: the model runs once on validation_data (or
testing_data), the softmax probabilities are kept in memory, and every
combination of

    CUTS_THRESHOLD   revert Cuts to Background when P(Cuts) ≤ threshold
    FIRES_THRESHOLD  revert Fires to Background when P(Fires) ≤ threshold
    Cuts closing radius
    MIN_PATCH_SIZE

is scored pixel by pixel against the labels (nodata ignored), as train.py does
for model selection. The current configs.py settings are always included, as
the baseline.

Writes RESULTS_DIR/<YYYYmmdd_HHMMSS>[_job<id>][_<RUN_NAME>]_ppsweep.json and a
.csv with one row per combination, and prints the best combinations by Cuts
F-beta (VAL_SCORE_BETA) among those whose Fires F1 is at most
--fires-tolerance below the baseline.

Tune on validation_data; use testing_data only to report the chosen settings.

Usage:
    python sweep_postprocess.py                       # checkpoint of the current run
    python sweep_postprocess.py --checkpoint path/to/best_model.pth --workers 16
    python sweep_postprocess.py --cuts-thresholds none,0.5,0.7,0.9 --min-sizes 25,100
"""

import argparse
import csv
import multiprocessing as mp
import os
import time
from datetime import datetime

import numpy as np
import torch
from torch.utils.data import DataLoader

import configs as C
import run_log
from dataset import ChangeDetectionDataset
from postprocess import postprocess_prediction, probs_to_classes
from predict import load_model

CUTS_ID  = next(k for k, v in C.CLASS_NAMES.items() if v == 'Cuts')
FIRES_ID = next(k for k, v in C.CLASS_NAMES.items() if v == 'Fires')

_PROBS = None    # (N, C, H, W) float16, set in each worker by _init
_LABELS = None   # (N, H, W) uint8, 255 = nodata


def _values(text, cast):
    """'none,0.5,0.7' → [None, 0.5, 0.7]"""
    return [None if v.strip().lower() == 'none' else cast(v) for v in text.split(',')]


def _with(values, current):
    """Grid values plus the current setting, in order, without duplicates."""
    out = list(values)
    if current not in out:
        out.append(current)
    return out


def _init(probs, labels):
    global _PROBS, _LABELS
    _PROBS, _LABELS = probs, labels


def _score(combo):
    """Confusion matrix (rows = label, cols = prediction) for one combination."""
    cuts_t, fires_t, cuts_r, min_size = combo
    radius = dict(C.CLOSING_RADIUS_PARAMS)
    radius[CUTS_ID] = cuts_r
    n = C.NUM_CLASSES
    cm = np.zeros((n, n), dtype=np.int64)
    for i in range(0, len(_PROBS), 32):
        preds = probs_to_classes(_PROBS[i:i + 32].astype(np.float32), C.CLASS_NAMES,
                                 cuts_t, fires_t)
        for pred, lb in zip(preds, _LABELS[i:i + 32]):
            pp = postprocess_prediction(pred.astype(np.uint8), min_size, radius,
                                        C.CLOSING_RADIUS_DEFAULT)
            valid = lb != 255
            cm += np.bincount(lb[valid].astype(np.int64) * n + pp[valid],
                              minlength=n * n).reshape(n, n)
    return combo, cm


def _row(combo, cm):
    cuts_t, fires_t, cuts_r, min_size = combo
    row = {"cuts_threshold": cuts_t, "fires_threshold": fires_t,
           "cuts_closing_radius": cuts_r, "min_patch_size": min_size}
    beta2 = C.VAL_SCORE_BETA ** 2
    for k, name in C.CLASS_NAMES.items():
        if k == 0:
            continue
        tp = cm[k, k]
        fp = cm[:, k].sum() - tp
        fn = cm[k, :].sum() - tp
        p = tp / (tp + fp) if tp + fp else 0.0
        r = tp / (tp + fn) if tp + fn else 0.0
        f1 = 2 * p * r / (p + r) if p + r else 0.0
        fb = (1 + beta2) * p * r / (beta2 * p + r) if p + r else 0.0
        row.update({f"{name}_precision": round(float(p), 4), f"{name}_recall": round(float(r), 4),
                    f"{name}_f1": round(float(f1), 4), f"{name}_fbeta": round(float(fb), 4)})
    return row


def _predict_probs(checkpoint, split, device):
    paths = {"val":  (C.VAL_PATH_A, C.VAL_PATH_B, C.VAL_PATH_LB),
             "test": (C.TEST_PATH_A, C.TEST_PATH_B, C.TEST_PATH_LB)}[split]
    loader = DataLoader(ChangeDetectionDataset(*paths, augment=False),
                        batch_size=C.BATCH_SIZE, shuffle=False, num_workers=4)
    model = load_model(checkpoint, device=device)
    probs, labels = [], []
    with torch.no_grad():
        for x, lb in loader:
            p = torch.softmax(model(x.to(device)), dim=1)
            probs.append(p.half().cpu().numpy())
            labels.append(lb.numpy().astype(np.uint8))   # 255 stays nodata
    return np.concatenate(probs), np.concatenate(labels)


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[1],
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--checkpoint", default=os.path.join(C.CHECKPOINT_DIR, "best_model.pth"))
    ap.add_argument("--split", choices=["val", "test"], default="val")
    ap.add_argument("--cuts-thresholds", default="none,0.5,0.6,0.7,0.8,0.9")
    ap.add_argument("--fires-thresholds", default=str(C.FIRES_THRESHOLD))
    ap.add_argument("--cuts-radii", default="0,1,2,3")
    ap.add_argument("--min-sizes", default="0,25,50,100")
    ap.add_argument("--fires-tolerance", type=float, default=0.02,
                    help="max drop of Fires F1 below the baseline (default 0.02)")
    ap.add_argument("--top", type=int, default=15)
    ap.add_argument("--workers", type=int,
                    default=int(os.environ.get("SLURM_CPUS_PER_TASK", os.cpu_count() or 1)))
    args = ap.parse_args()

    started = datetime.now()
    t0 = time.time()
    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")

    baseline = (C.CUTS_THRESHOLD, C.FIRES_THRESHOLD,
                C.CLOSING_RADIUS_PARAMS[CUTS_ID], C.MIN_PATCH_SIZE)
    grid = [(ct, ft, cr, ms)
            for ct in _with(_values(args.cuts_thresholds, float), baseline[0])
            for ft in _with(_values(args.fires_thresholds, float), baseline[1])
            for cr in _with(_values(args.cuts_radii, int), baseline[2])
            for ms in _with(_values(args.min_sizes, int), baseline[3])]

    print(f"Checkpoint: {args.checkpoint}")
    probs, labels = _predict_probs(args.checkpoint, args.split, device)
    print(f"{args.split}: {len(probs)} chips predicted in {time.time() - t0:.0f} s; "
          f"scoring {len(grid)} combinations on {args.workers} workers")

    ctx = mp.get_context("fork" if "fork" in mp.get_all_start_methods() else "spawn")
    with ctx.Pool(args.workers, initializer=_init, initargs=(probs, labels)) as pool:
        rows = [_row(combo, cm) for combo, cm in pool.imap_unordered(_score, grid)]

    key = lambda r: (r["cuts_threshold"], r["fires_threshold"],
                     r["cuts_closing_radius"], r["min_patch_size"])
    base = next(r for r in rows if key(r) == baseline)
    fires_min = base["Fires_f1"] - args.fires_tolerance
    ranked = sorted((r for r in rows if r["Fires_f1"] >= fires_min),
                    key=lambda r: r["Cuts_fbeta"], reverse=True)
    rows.sort(key=lambda r: r["Cuts_fbeta"], reverse=True)

    out = run_log.results_path(started, "ppsweep")
    run_log.write_json(out, {
        "run": {**run_log.run_info(started, device), "elapsed_s": round(time.time() - t0, 1)},
        "checkpoint": run_log.checkpoint_info(args.checkpoint),
        "split": args.split, "chips": len(probs),
        "score": {"class": "Cuts", "beta": C.VAL_SCORE_BETA,
                  "fires_f1_min": round(fires_min, 4)},
        "baseline": base,
        "best": ranked[0] if ranked else None,
        "rows": rows,
        "config": run_log.config_snapshot(),
    })
    with open(out.with_suffix(".csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)

    def show(r):
        return (f"cuts_t {str(r['cuts_threshold']):>4}  fires_t {str(r['fires_threshold']):>4}  "
                f"cuts_r {r['cuts_closing_radius']}  min {r['min_patch_size']:>3}   "
                f"Cuts P/R/F1/Fb {r['Cuts_precision']:.3f}/{r['Cuts_recall']:.3f}/"
                f"{r['Cuts_f1']:.3f}/{r['Cuts_fbeta']:.3f}   "
                f"Fires P/R/F1 {r['Fires_precision']:.3f}/{r['Fires_recall']:.3f}/{r['Fires_f1']:.3f}")

    print(f"\nBaseline (configs.py):\n  {show(base)}")
    print(f"\nTop {args.top} by Cuts F{C.VAL_SCORE_BETA:g} with Fires F1 >= {fires_min:.3f}:")
    for r in ranked[:args.top]:
        print(f"  {show(r)}")
    print(f"\nResults: {out}  (+ .csv)   {time.time() - t0:.0f} s")


if __name__ == "__main__":
    main()
