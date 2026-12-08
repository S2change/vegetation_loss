"""
make_aug_grid.py — writes aug_grid.tsv, the second sweep for train_array.sbatch.

The first sweep (loss_grid.tsv) stopped every run at epoch 100, before the
low-learning-rate phase, and its validation scores jumped from epoch to epoch.
This sweep takes its two best loss settings and trains all NUM_EPOCHS epochs
(no early stopping) with a moving average of the weights (EMA_DECAY), with and
without radiometric augmentation (RADIOMETRIC_AUG), on two seeds.

Usage:
    python make_aug_grid.py
Then submit from the code folder:
    sbatch --array=1-8%4 --export=ALL,GRID=sweeps/aug_grid.tsv train_array.sbatch
"""

import itertools
import json
from pathlib import Path

CUTS_TVERSKY = [(0.4, 0.6), (0.5, 0.5)]   # (alpha → recall, beta → precision)
CUTS_CE_WEIGHT = 2.0
CE_WEIGHT = 0.5
EMA_DECAY = 0.998                         # ~10 epochs of 52 batches
AUG = {"gain": 0.1, "band_gain": 0.03, "offset": 0.01, "noise": 0.005, "p": 0.8}
SEEDS = [42, 43]
BACKGROUND_W, FIRES_W = 1.0, 2.0


def main():
    lines = []
    for (a, b), aug, seed in itertools.product(CUTS_TVERSKY, [False, True], SEEDS):
        overrides = {
            "TVERSKY_PARAMS": {"1": [a, b]},
            "CLASS_WEIGHTS": [BACKGROUND_W, CUTS_CE_WEIGHT, FIRES_W],
            "CE_WEIGHT": CE_WEIGHT,
            "SEED": seed,
            "RESUME_CHECKPOINT": None,
            "PATIENCE": None,
            "EMA_DECAY": EMA_DECAY,
            "RADIOMETRIC_AUG": AUG if aug else None,
        }
        name = (f"tv{a:g}-{b:g}_cw{CUTS_CE_WEIGHT:g}_ce{CE_WEIGHT:g}_ema"
                f"{'_aug' if aug else ''}_s{seed}")
        lines.append(f"{name}\t{json.dumps(overrides)}")

    out = Path(__file__).with_name("aug_grid.tsv")
    out.write_text("\n".join(lines) + "\n", newline="\n")   # LF: read by bash on Linux
    print(f"{len(lines)} runs -> {out}")
    print(f"Submit:  sbatch --array=1-{len(lines)}%4 --export=ALL,GRID=sweeps/aug_grid.tsv train_array.sbatch")


if __name__ == "__main__":
    main()
