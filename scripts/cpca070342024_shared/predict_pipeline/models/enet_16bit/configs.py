"""
configs.py — Inference-only configuration for EfficientNet-B2 U-Net.

Training parameters are intentionally omitted.
Update Test_weight_path (or copy best_model.pth into weights/) before inference.
"""

import os
import numpy as np

USE_CUDA = True

# ── Input channels ─────────────────────────────────────────────────────────────
# B2-B12 ordering
NUM_BANDS = 10

# ── Radiometric scaling ────────────────────────────────────────────────────────
# uint16 reflectance divided by SCALE_FACTOR → [0, 1] float32.
# No per-chip or per-band normalisation; absolute spectral values are preserved.
SCALE_FACTOR  = 10000
NODATA_UINT16 = 65535   # sentinel in input chips
NODATA_UINT8  = 255     # sentinel in prediction output

# ── Post-processing ────────────────────────────────────────────────────────────
# The Cuts threshold, the Cuts closing radius and the 100-pixel minimum patch (here
# the tile floor MIN_TILE_PATCH_M2 = 10000 m^2, applied after voting) were
# tuned with scripts/efficientnet_b2/sweep_postprocess.py on validation_data (Dec 2026;
# same values as scripts/efficientnet_b2/configs.py). On testing_data, chip by chip:
# Cuts precision 0.670 -> 0.721, recall 0.618 -> 0.588, Fires F1 unchanged.
# Previous values: CUTS_THRESHOLD None (0.5 "promote", which never changed a pixel),
# Cuts radius 3, tile floor 5000 m^2.

# Chip-level small-component removal (pixels). NOT applied by the distribute
# pipeline: predict_block.py closes chips with remove_small=False, because removing
# small pieces before voting would drop candidate pixels of patches cut by the chip
# edge or by a shift. Patch size is filtered only after voting: MIN_PATCH_M2 per
# block, then MIN_TILE_PATCH_M2 per tile (below). Kept at the historical 25 as the
# fallback of chip_records.postprocess_prediction(remove_small=True).
MIN_PATCH_SIZE = 25
CLOSING_RADIUS = 3    # morphological closing radius (fallback for unlisted classes)

# Per-class closing radii — both chip-level and block-level closing read this
# dict so the rule stays consistent.  Keys are grouped class IDs (1=Cuts, 2=Fires).
CLOSING_RADII = {1: 1, 2: 1}

# Tile-level (final) patch-area floor in m^2, used by submit_tile.sh when the
# MIN_TILE_PATCH_M2 env var is unset: 10000 m^2 = 100 pixels at 10 m = MIN_PATCH_SIZE.
MIN_TILE_PATCH_M2 = 10000

# ── Per-class inference thresholds ─────────────────────────────────────────────
# Same rule as scripts/efficientnet_b2/postprocess.probs_to_classes: the class of a
# pixel is the most probable one; then
# Cuts pixels where P(Cuts) ≤ this value are reverted to Background.
# Set to None to disable.
CUTS_THRESHOLD = 0.8

# Fires pixels where P(Fires) ≤ this value are reverted to Background.
# Set to None to disable.
FIRES_THRESHOLD = 0.8

# ── Class definitions ──────────────────────────────────────────────────────────
NUM_CLASSES  = 3
CLASS_NAMES  = {0: 'Background', 1: 'Cuts', 2: 'Fires'}
CLASS_COLORS = {0: (0, 0, 0, 0), 1: (255, 165, 0, 255), 2: (220, 20, 60, 255)}

# ── Inference weights ──────────────────────────────────────────────────────────
# Default: weights/best_model.pth alongside this file.
_here = os.path.dirname(os.path.abspath(__file__))
Test_weight_path = os.path.join(_here, "weights", "best_model.pth")
