"""
test.py

Run inference on testing_data/ and save per-chip predictions as GeoTIFF.

Loads the model once via predict.load_model, runs predict_before_after_chips
for raw predictions (0/1/2/255), then applies morphological post-processing
via postprocess.postprocess_prediction before saving.

Usage:
    python test.py
"""

import shutil
import time
import numpy as np
import rasterio
import torch
from pathlib import Path

import configs as C
from predict import load_model, predict_before_after_chips
from postprocess import postprocess_prediction

# ── Checkpoint to evaluate ────────────────────────────────────────────────────
WEIGHTS_PATH = Path(C.CHECKPOINT_DIR) / "best_model.pth"

# ── I/O folders ───────────────────────────────────────────────────────────────
BEFORE_DIR = Path(C.TEST_PATH_A)
AFTER_DIR  = Path(C.TEST_PATH_B)
OUT_DIR    = Path(C.TEST_DET_PATH)


def _read_tif(path):
    """Return (H, W, C) uint16 array."""
    with rasterio.open(path) as src:
        arr = src.read()          # (C, H, W)
    return arr.transpose(1, 2, 0)


def main():
    t0 = time.time()
    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    print(f"Device: {device}")

    model = load_model(WEIGHTS_PATH, device=device)
    print(f"Weights: {WEIGHTS_PATH}")

    if OUT_DIR.exists():
        shutil.rmtree(OUT_DIR)
    OUT_DIR.mkdir(parents=True)

    stems = sorted(p.stem for p in BEFORE_DIR.glob("*.tif"))
    print(f"Test chips: {len(stems)}")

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

        print(f"  [{i + len(batch_stems)}/{len(stems)}] processed")

    print(f"Done. {len(stems)} chips in {time.time() - t0:.1f} s → {OUT_DIR}")


if __name__ == "__main__":
    main()
