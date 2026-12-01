"""
test.py

Run inference on testing_data/ and save per-chip predictions as GeoTIFF.

Loads the model once via predict.load_model, runs predict_before_after_chips
for raw predictions (0/1/2/255), then applies morphological post-processing
via postprocess.postprocess_prediction before saving.

The post-processed predictions are compared with testing_data/label, and a
results file is written for each run to RESULTS_DIR, named
<YYYYmmdd_HHMMSS>[_job<SLURM_JOB_ID>]_test.json. It records the time, the
checkpoint used, all configuration parameters and the test metrics, so runs
with different settings can be compared (see run_log.py).

Usage:
    python test.py
"""

import shutil
import time
from datetime import datetime
import numpy as np
import rasterio
import torch
from pathlib import Path
from PIL import Image

import configs as C
import run_log
from predict import load_model, predict_before_after_chips
from postprocess import postprocess_prediction

# ── Checkpoint to evaluate ────────────────────────────────────────────────────
WEIGHTS_PATH = Path(C.CHECKPOINT_DIR) / "best_model.pth"

# ── I/O folders ───────────────────────────────────────────────────────────────
BEFORE_DIR  = Path(C.TEST_PATH_A)
AFTER_DIR   = Path(C.TEST_PATH_B)
LABEL_DIR   = Path(C.TEST_PATH_LB)
OUT_DIR     = Path(C.TEST_DET_PATH)

_REMAP = np.array(C.CLASS_REMAP, dtype=np.uint8)


def _read_tif(path):
    """Return (H, W, C) uint16 array."""
    with rasterio.open(path) as src:
        arr = src.read()          # (C, H, W)
    return arr.transpose(1, 2, 0)


def _read_label(path):
    """Return (H, W) uint8 label remapped to 0..NUM_CLASSES-1 (255 = nodata),
    the same way dataset.py does for training."""
    lb = np.array(Image.open(path), dtype=np.uint8)
    nodata = lb == C.NODATA_UINT8
    out = _REMAP[np.clip(lb, 0, len(_REMAP) - 1)]
    out[nodata] = C.NODATA_UINT8
    return out


def _metrics(cm):
    """Per-class precision/recall/F1/IoU and overall accuracy from a confusion
    matrix with rows = label, columns = prediction."""
    per_class = {}
    for k, name in C.CLASS_NAMES.items():
        tp = int(cm[k, k])
        fp = int(cm[:, k].sum() - tp)
        fn = int(cm[k, :].sum() - tp)
        prec = tp / (tp + fp) if tp + fp else 0.0
        rec  = tp / (tp + fn) if tp + fn else 0.0
        f1   = 2 * prec * rec / (prec + rec) if prec + rec else 0.0
        iou  = tp / (tp + fp + fn) if tp + fp + fn else 0.0
        per_class[name] = {"precision": round(prec, 4), "recall": round(rec, 4),
                           "f1": round(f1, 4), "iou": round(iou, 4),
                           "label_pixels": int(cm[k, :].sum())}
    total = int(cm.sum())
    return {
        "overall_accuracy": round(float(np.trace(cm)) / total, 4) if total else 0.0,
        "per_class": per_class,
        "confusion_matrix": {"rows_label_cols_prediction": list(C.CLASS_NAMES.values()),
                             "matrix": cm.tolist()},
    }


def _write_results(started, device, n_chips, n_missing_labels, cm, elapsed):
    run = run_log.run_info(started, device)
    run["elapsed_s"] = round(elapsed, 1)
    results = {
        "run": run,
        "checkpoint": run_log.checkpoint_info(WEIGHTS_PATH),
        "test_data": {"chips": n_chips, "chips_without_label": n_missing_labels,
                      "pixels_evaluated": int(cm.sum())},
        "metrics": _metrics(cm),
        "config": run_log.config_snapshot(),
    }
    out = run_log.results_path(started, "test")
    run_log.write_json(out, results)
    return out, results


def main():
    t0 = time.time()
    started = datetime.now()
    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    print(f"Device: {device}")

    model = load_model(WEIGHTS_PATH, device=device)
    print(f"Weights: {WEIGHTS_PATH}")

    if OUT_DIR.exists():
        shutil.rmtree(OUT_DIR)
    OUT_DIR.mkdir(parents=True)

    stems = sorted(p.stem for p in BEFORE_DIR.glob("*.tif"))
    print(f"Test chips: {len(stems)}")

    n = C.NUM_CLASSES
    cm = np.zeros((n, n), dtype=np.int64)   # rows = label, cols = prediction
    missing_labels = []

    for i in range(0, len(stems), C.BATCH_SIZE):
        batch_stems = stems[i : i + C.BATCH_SIZE]

        before_batch = [_read_tif(str(BEFORE_DIR / f"{s}.tif")) for s in batch_stems]
        after_batch  = [_read_tif(str(AFTER_DIR  / f"{s}.tif")) for s in batch_stems]

        # Raw predictions: 0/1/2 (class) or 255 (nodata)
        preds = predict_before_after_chips(before_batch, after_batch, model,
                                           device=device)  # (B, H, W)

        # Post-processing: closing + small-component removal (nodata=255 excluded)
        preds = np.stack([
            postprocess_prediction(preds[j], C.MIN_PATCH_SIZE,
                                   C.CLOSING_RADIUS_PARAMS, C.CLOSING_RADIUS_DEFAULT)
            for j in range(len(batch_stems))
        ])

        for j, stem in enumerate(batch_stems):
            with rasterio.open(BEFORE_DIR / f"{stem}.tif") as src:
                profile = src.profile.copy()
            profile.update(dtype="uint8", count=1, compress="lzw", nodata=C.NODATA_UINT8)

            with rasterio.open(OUT_DIR / f"{stem}.tif", "w", **profile) as dst:
                dst.write(preds[j].astype("uint8"), 1)

            # Accumulate the confusion matrix, ignoring nodata in label or prediction
            label_path = LABEL_DIR / f"{stem}.png"
            if not label_path.exists():
                missing_labels.append(stem)
                continue
            lb = _read_label(label_path)
            pr = preds[j].astype(np.uint8)
            valid = (lb != C.NODATA_UINT8) & (pr != C.NODATA_UINT8)
            cm += np.bincount(lb[valid].astype(np.int64) * n + pr[valid],
                              minlength=n * n).reshape(n, n)

        print(f"  [{i + len(batch_stems)}/{len(stems)}] processed")

    elapsed = time.time() - t0
    print(f"Done. {len(stems)} chips in {elapsed:.1f} s → {OUT_DIR}")
    if missing_labels:
        print(f"WARNING: {len(missing_labels)} chips have no label and were not scored, "
              f"e.g. {missing_labels[:3]}")

    out, results = _write_results(started, device, len(stems), len(missing_labels), cm, elapsed)
    m = results["metrics"]
    print(f"\nTest metrics (post-processed, {results['test_data']['pixels_evaluated']:,} pixels):")
    print(f"  overall accuracy {m['overall_accuracy']:.3f}")
    for name, s in m["per_class"].items():
        print(f"  {name:<11} prec {s['precision']:.3f}  rec {s['recall']:.3f}  "
              f"F1 {s['f1']:.3f}  IoU {s['iou']:.3f}")
    print(f"Results file: {out}")


if __name__ == "__main__":
    main()
