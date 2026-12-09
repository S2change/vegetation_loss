"""
make_cv_grid.py — writes cv_grid.tsv: the cross-validation sweep for train_array.sbatch.

Why: in the earlier sweeps (loss, EMA / augmentation, architecture, 300 epochs)
the validation ranking did not carry over to testing_data. The 180 validation
chips are too few, and choosing the best epoch on them favours high-precision,
low-recall epochs. This sweep compares the candidates by K-fold cross-validation
on the pooled training_data + validation_data chips (sweeps/cv_folds.json,
spatially grouped folds), with three seeds per fold. The fold models of a
configuration also form an ensemble, scored on testing_data by evaluate_cv.py.

Every run: from ImageNet weights, all NUM_EPOCHS epochs (no early stopping), best
epoch only if validation Fires F1 >= FIRES_F1_MIN. All loss and model settings
are written out in full, so the runs do not depend on the defaults in configs.py.

Line order: seed, then configuration, then fold, so a full 5-fold CV of every
configuration for the first seed is done first.

Usage:
    python make_cv_grid.py
Then submit from the code folder (it prints the array range):
    sbatch --array=1-105%10 --export=ALL,GRID=sweeps/cv_grid.tsv train_array.sbatch
When it has finished:
    sbatch evaluate_cv.sbatch
"""

import json
from pathlib import Path

K = 5                 # must match sweeps/cv_folds.json
SEEDS = [42, 43, 44]
FIRES_F1_MIN = 0.9

# Settings shared by every run: the current recipe (U-Net / EfficientNet-B2, loss of
# configs.py as of Dec 2026, 150 epochs)
BASE = {
    "ARCH": "Unet",
    "ENCODER": "efficientnet-b2",
    "DECODER_ATTENTION": None,
    "NUM_EPOCHS": 150,
    "TVERSKY_PARAMS": {"1": [0.8, 0.2], "2": [0.5, 0.5]},
    "CLASS_WEIGHTS": [1.0, 4.0, 2.0],
    "CE_WEIGHT": 0.5,
    "EMA_DECAY": None,
    "RADIOMETRIC_AUG": None,
    "RESUME_CHECKPOINT": None,
    "PATIENCE": None,
    "VAL_MIN_F1": {"Fires": FIRES_F1_MIN},
}

# (configuration name, settings that differ from BASE); first = baseline
CONFIGS = [
    ("unet_b2",         {}),
    ("unet_b2_e300",    {"NUM_EPOCHS": 300}),
    ("unet_b2_tv55cw2", {"TVERSKY_PARAMS": {"1": [0.5, 0.5]}, "CLASS_WEIGHTS": [1.0, 2.0, 2.0]}),
    ("unet_b2_scse",    {"DECODER_ATTENTION": "scse"}),
    ("unet_b4",         {"ENCODER": "efficientnet-b4"}),
    ("unet_b4_e300",    {"ENCODER": "efficientnet-b4", "NUM_EPOCHS": 300}),
    ("unetpp_b2",       {"ARCH": "UnetPlusPlus"}),
]


def main():
    lines = []
    for seed in SEEDS:
        for name, changes in CONFIGS:
            for fold in range(K):
                overrides = {**BASE, **changes, "SEED": seed, "CV_FOLD": fold}
                lines.append(f"cv_{name}_f{fold}_s{seed}\t{json.dumps(overrides)}")

    out = Path(__file__).with_name("cv_grid.tsv")
    out.write_text("\n".join(lines) + "\n", newline="\n")   # LF: read by bash on Linux
    print(f"{len(lines)} runs -> {out}")
    print(f"Submit:  sbatch --array=1-{len(lines)}%10 --export=ALL,GRID=sweeps/cv_grid.tsv "
          f"train_array.sbatch")


if __name__ == "__main__":
    main()
