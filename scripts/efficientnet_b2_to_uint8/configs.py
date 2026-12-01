"""
configs.py — all hyper-parameters for the EfficientNet-B2 U-Net experiment.
Mirrors the class structure of AAA_Configs.py but is self-contained.
"""

import os

# ── Data paths ────────────────────────────────────────────────────────────────
working_dir   = r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5"
TRAIN_PATH_A  = os.path.join(working_dir, "training_data",   "before")
TRAIN_PATH_B  = os.path.join(working_dir, "training_data",   "after")
TRAIN_PATH_LB = os.path.join(working_dir, "training_data",   "label")
VAL_PATH_A    = os.path.join(working_dir, "validation_data", "before")
VAL_PATH_B    = os.path.join(working_dir, "validation_data", "after")
VAL_PATH_LB   = os.path.join(working_dir, "validation_data", "label")
TEST_PATH_A   = os.path.join(working_dir, "testing_data",    "before")
TEST_PATH_B   = os.path.join(working_dir, "testing_data",    "after")
TEST_PATH_LB  = os.path.join(working_dir, "testing_data",    "label")
TEST_DET_PATH  = os.path.join(working_dir, "testing_data",  "predictions")
EXAMPLES_DIR   = os.path.join(working_dir, "testing_data",  "examples_png")
CHECKPOINT_DIR = os.path.join(working_dir, "checkpoints_effb2")

# ── Classes ───────────────────────────────────────────────────────────────────
# Original 5 classes → 3 grouped classes (same grouping as bacdm)
#   orig 0 (Background), 3 (AgriLoss) → 0
#   orig 1 (ClearCuts),  2 (OtherCuts) → 1
#   orig 4 (Fires)                     → 2
CLASS_REMAP = [0, 1, 1, 0, 2]   # index = original class value
NUM_ORIG_CLASSES = 5
NUM_CLASSES = 3
CLASS_NAMES = {0: "Background", 1: "Cuts", 2: "Fires"}


# ── Normalisation (same ImageNet-pattern as bacdm, repeated over 10 bands) ───
NORM_MEAN = (0.485, 0.456, 0.406, 0.485, 0.456, 0.406, 0.485, 0.456, 0.406, 0.485)
NORM_STD  = (0.229, 0.224, 0.225, 0.229, 0.224, 0.225, 0.229, 0.224, 0.225, 0.229)

# ── Training ──────────────────────────────────────────────────────────────────
BATCH_SIZE   = 8
NUM_EPOCHS   = 150
PATIENCE = 10  # early stopping: halt if val Cuts F1 does not improve for this many epochs
LR_INIT      = 0.01
LR_MIN       = 1e-4
WEIGHT_DECAY = 5e-4
MOMENTUM     = 0.9
SEED         = 42

# ── Loss ──────────────────────────────────────────────────────────────────────
CLASS_WEIGHTS   = [1.0, 4.0, 2.0]   # Background, Cuts (rare), Fires
CE_WEIGHT       = 0.5               # CE fraction; (1-CE_WEIGHT) → Tversky Dice
# Per-class Tversky (alpha=recall weight, beta=precision weight)
TVERSKY_PARAMS  = {1: (0.8, 0.2), 2: (0.5, 0.5)}
TVERSKY_DEFAULT = (0.6, 0.4)

# ── Post-processing ───────────────────────────────────────────────────────────
CUTS_THRESHOLD         = 0.3   # if P(Cuts) > threshold, force pixel to Cuts
MIN_PATCH_SIZE         = 25    # remove connected components smaller than this (pixels)
CLOSING_RADIUS_DEFAULT = 1
_CLOSING_RADIUS_BY_NAME = {'Cuts': 3, 'Fires': 1}
CLOSING_RADIUS_PARAMS  = {k: _CLOSING_RADIUS_BY_NAME.get(v, CLOSING_RADIUS_DEFAULT)
                           for k, v in CLASS_NAMES.items()}

# ── Input ─────────────────────────────────────────────────────────────────────
NUM_BANDS     = 10
CHIP_SIZE     = 256
NODATA_UINT16 = 65535
NODATA_UINT8  = 255   # nodata sentinel in uint8 predictions and labels

# ── Visualisation ─────────────────────────────────────────────────────────────
# 1-based band indices used for RGB display; band order is B12,B11,...,B2
DISPLAY_BANDS = (3, 8, 9)   # approx NIR / Red / Green
CLASS_COLORS  = {
    0: (  0,   0,   0,   0),   # Background — fully transparent
    1: (255, 165,   0, 200),   # Cuts       — orange
    2: (220,  20,  60, 200),   # Fires      — crimson
}
