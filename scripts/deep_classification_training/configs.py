"""
configs.py — all hyper-parameters for the EfficientNet-B2 U-Net experiment.
Mirrors the class structure of AAA_Configs.py but is self-contained.

Two environment variables change the settings without editing this file, so
one Slurm job array can run a grid of experiments (see train_array.sbatch):

  EFFB2_RUN_NAME   name of the run. Checkpoints, test predictions and example
                   PNGs then go to sub-folders named after the run, the
                   results files carry the name, and training starts from
                   ImageNet weights unless RESUME_CHECKPOINT is overridden.
  EFFB2_OVERRIDES  JSON object {SETTING: value} applied at the end of this
                   file, e.g.
                     {"CLASS_WEIGHTS": [1.0, 2.0, 2.0],
                      "TVERSKY_PARAMS": {"1": [0.5, 0.5]}, "SEED": 43}
                   Dict settings are merged key by key (here the Fires entry
                   of TVERSKY_PARAMS is kept). An unknown name is an error.
"""

import json
import os

# ── Run name ──────────────────────────────────────────────────────────────────
RUN_NAME = os.environ.get("EFFB2_RUN_NAME") or None
_RUN_SUB = (RUN_NAME,) if RUN_NAME else ()

# ── Data paths ────────────────────────────────────────────────────────────────
# On Deucalion, set EFFB2_WORKDIR in the Slurm script; locally the Windows path is used.
working_dir   = os.environ.get("EFFB2_WORKDIR", r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5")
TRAIN_PATH_A  = os.path.join(working_dir, "training_data",   "before")
TRAIN_PATH_B  = os.path.join(working_dir, "training_data",   "after")
TRAIN_PATH_LB = os.path.join(working_dir, "training_data",   "label")
VAL_PATH_A    = os.path.join(working_dir, "validation_data", "before")
VAL_PATH_B    = os.path.join(working_dir, "validation_data", "after")
VAL_PATH_LB   = os.path.join(working_dir, "validation_data", "label")
TEST_PATH_A   = os.path.join(working_dir, "testing_data",    "before")
TEST_PATH_B   = os.path.join(working_dir, "testing_data",    "after")
TEST_PATH_LB  = os.path.join(working_dir, "testing_data",    "label")
TEST_DET_PATH  = os.path.join(working_dir, "testing_data",  "predictions", *_RUN_SUB)
EXAMPLES_DIR   = os.path.join(working_dir, "testing_data",  "examples_png", *_RUN_SUB)
RESULTS_DIR    = os.path.join(working_dir, "results")   # one JSON file per train.py / test.py run (run_log.py)
CHECKPOINT_DIR    = os.path.join(working_dir, "checkpoints_effb2", *_RUN_SUB)
# Weights to start training from; None = ImageNet. A named run starts from ImageNet,
# so the runs of a sweep are comparable; otherwise training resumes from the last best model.
RESUME_CHECKPOINT = None if RUN_NAME else os.path.join(CHECKPOINT_DIR, "best_model.pth")

# ── Cross-validation ──────────────────────────────────────────────────────────
# CV_FOLD = k (0 .. K-1): train on the chips of training_data + validation_data
# that are not in fold k and validate on fold k; the folds are in CV_FOLDS_FILE
# (written by sweeps/make_cv_folds.py, spatially grouped). None = the fixed
# training_data / validation_data split.
CV_FOLD       = None
CV_FOLDS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sweeps", "cv_folds.json")

# ── Classes ───────────────────────────────────────────────────────────────────
# Original 5 classes → 3 grouped classes (same grouping as bacdm)
#   orig 0 (Background), 3 (AgriLoss) → 0
#   orig 1 (ClearCuts),  2 (OtherCuts) → 1
#   orig 4 (Fires)                     → 2
CLASS_REMAP = [0, 1, 1, 0, 2]   # index = original class value
NUM_ORIG_CLASSES = 5
NUM_CLASSES = 3
CLASS_NAMES = {0: "Background", 1: "Cuts", 2: "Fires"}


# ── Radiometric scaling ───────────────────────────────────────────────────────
# Divide uint16 reflectance by SCALE_FACTOR to obtain [0, 1] float32 tensors.
# No per-chip or per-band normalisation is applied; absolute spectral values
# are preserved so before/after signatures remain comparable.
SCALE_FACTOR = 10000

# ── Model architecture ────────────────────────────────────────────────────────
# segmentation_models_pytorch decoder and encoder. Training writes these to
# CHECKPOINT_DIR/model_info.json, and predict.load_model rebuilds the network
# from that file (checkpoints without it are U-Net / efficientnet-b2).
ARCH              = "Unet"              # "Unet" or "UnetPlusPlus"
ENCODER           = "efficientnet-b2"   # e.g. "efficientnet-b3", "efficientnet-b4"
DECODER_ATTENTION = None                # None or "scse" (spatial + channel attention in the decoder)

# ── Training ──────────────────────────────────────────────────────────────────
BATCH_SIZE   = 16
NUM_EPOCHS   = 150
PATIENCE = 25  # early stopping: halt if val score does not improve for this many epochs; None = no early stopping
# Early stopping only from this epoch on: with the cosine schedule the learning rate is
# still high (and the validation score noisy) in the first epochs, so an early lucky epoch
# could otherwise end the run before the low-learning-rate phase. 0 = from the start.
EARLY_STOP_START = 100
LR_INIT      = 0.01
LR_MIN       = 1e-4
WEIGHT_DECAY = 5e-4
MOMENTUM     = 0.9
SEED         = 42
# Exponential moving average of the weights, updated after every training batch;
# validation and the saved checkpoints then use the averaged weights, which vary
# less from epoch to epoch. With ~52 batches per epoch, 0.998 averages over
# roughly the last 10 epochs. None = off (validate the raw weights).
EMA_DECAY    = None

# ── Augmentation (training chips only) ────────────────────────────────────────
# Every training chip gets a random flip / 90° rotation (dataset.py). Radiometric
# augmentation, applied separately to the before and the after image (to mimic
# differences in atmosphere, illumination and sensor between the two dates):
#   gain       reflectance × U(1-gain, 1+gain), one factor per image
#   band_gain  plus × U(1-band_gain, 1+band_gain) per band
#   offset     + U(-offset, offset) per image (reflectance units, 0-1)
#   noise      + Gaussian noise with this standard deviation per pixel
#   p          probability of augmenting each image
# NoData pixels stay 0. None = off. Example:
#   {"gain": 0.1, "band_gain": 0.03, "offset": 0.01, "noise": 0.005, "p": 0.8}
RADIOMETRIC_AUG = None

# ── Model selection (validation score) ───────────────────────────────────────
# The best epoch maximises the F-beta score of VAL_SCORE_CLASS on validation_data
# (after post-processing). beta < 1 weights precision more than recall:
# 1.0 = F1, 0.5 = F0.5.
VAL_SCORE_CLASS = 'Cuts'
VAL_SCORE_BETA  = 0.5
# Minimum validation F1 per class for an epoch to be eligible as best, e.g.
# {'Fires': 0.80}; {} = no constraint. Early-stopping patience only starts
# counting once an epoch has been eligible.
VAL_MIN_F1 = {}

# ── Loss ──────────────────────────────────────────────────────────────────────
CLASS_WEIGHTS   = [1.0, 4.0, 2.0]   # Background, Cuts (rare), Fires
CE_WEIGHT       = 0.5               # CE fraction; (1-CE_WEIGHT) → Tversky Dice
# Per-class Tversky (alpha weights false negatives → recall, beta weights false positives → precision)
TVERSKY_PARAMS  = {1: (0.8, 0.2), 2: (0.5, 0.5)}
TVERSKY_DEFAULT = (0.6, 0.4)

# ── Class decision + post-processing ──────────────────────────────────────────
# The class of a pixel is the most probable one, then:
# (Cuts threshold 0.8, Cuts radius 1 and min size 100 were chosen with sweep_postprocess.py
#  on validation_data, Dec 2026: on testing_data Cuts precision 0.670 -> 0.721, recall
#  0.618 -> 0.588, Fires F1 unchanged; before: None / 3 / 25.)
CUTS_THRESHOLD         = 0.8   # if P(Cuts)  ≤ threshold, revert Cuts to Background; None = disabled
FIRES_THRESHOLD        = 0.8   # if P(Fires) ≤ threshold, revert Fires to Background; None = disabled
MIN_PATCH_SIZE         = 100   # remove connected components smaller than this (pixels)
CLOSING_RADIUS_DEFAULT = 1
CLOSING_RADIUS_BY_NAME = {'Cuts': 1, 'Fires': 1}   # override this one; CLOSING_RADIUS_PARAMS follows

# ── Input ─────────────────────────────────────────────────────────────────────
NUM_BANDS     = 10
CHIP_SIZE     = 256
NODATA_UINT16 = 65535
NODATA_UINT8  = 255   # nodata sentinel in uint8 predictions and labels

# ── Visualisation ─────────────────────────────────────────────────────────────
# 1-based band indices used for RGB display; band order is B2,...,B12
DISPLAY_BANDS = (8, 3, 2)   # B8A, B4, B3 — NIR / Red / Green
CLASS_COLORS  = {
    0: (  0,   0,   0,   0),   # Background — fully transparent
    1: (255, 165,   0, 200),   # Cuts       — orange
    2: (220,  20,  60, 200),   # Fires      — crimson
}


# ── Overrides from EFFB2_OVERRIDES ────────────────────────────────────────────
def _like(current, value):
    """Give a JSON value the shape of the current setting: int dict keys,
    tuples instead of lists, and dicts merged key by key."""
    if isinstance(current, dict) and isinstance(value, dict):
        int_keys = bool(current) and all(isinstance(k, int) for k in current)
        merged = dict(current)
        for k, v in value.items():
            k = int(k) if int_keys else k
            merged[k] = _like(current.get(k), v)
        return merged
    if isinstance(current, tuple) and isinstance(value, list):
        return tuple(value)
    return value


OVERRIDES = json.loads(os.environ.get("EFFB2_OVERRIDES") or "{}")
for _name, _value in OVERRIDES.items():
    if _name == "CLOSING_RADIUS_PARAMS":
        raise KeyError("Override CLOSING_RADIUS_BY_NAME, not CLOSING_RADIUS_PARAMS")
    if not _name.isupper() or _name not in globals():
        raise KeyError(f"EFFB2_OVERRIDES: unknown setting {_name!r}")
    globals()[_name] = _like(globals()[_name], _value)

# Derived settings, computed after the overrides
CLOSING_RADIUS_PARAMS = {k: CLOSING_RADIUS_BY_NAME.get(v, CLOSING_RADIUS_DEFAULT)
                         for k, v in CLASS_NAMES.items()}
