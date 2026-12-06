"""
make_loss_grid.py — writes loss_grid.tsv, the list of runs for train_array.sbatch.

One line per run: <run name> <TAB> <JSON overrides for configs.py>.
Line k (1-based) is run by array task k. Edit the lists below and re-run;
then submit with --array=1-<number of lines>, which this script prints.

The grid varies only the Cuts terms of the loss (Tversky alpha/beta and the
cross-entropy class weight), with Fires and Background unchanged, and repeats
each configuration with several seeds. Every run starts from ImageNet weights.

Usage:
    python make_loss_grid.py
    python make_loss_grid.py --fires-f1-min 0.80    # only accept epochs with Fires F1 ≥ 0.80
"""

import argparse
import itertools
import json
from pathlib import Path

CUTS_TVERSKY = [(0.8, 0.2), (0.6, 0.4), (0.5, 0.5), (0.4, 0.6)]   # (alpha → recall, beta → precision); first = current
CUTS_CE_WEIGHT = [4.0, 2.0, 1.5]                                   # first = current
CE_WEIGHT = [0.5]                                                  # e.g. [0.3, 0.5, 0.7] for a second stage
SEEDS = [42, 43]
BACKGROUND_W, FIRES_W = 1.0, 2.0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--fires-f1-min", type=float, default=None,
                    help="set VAL_MIN_F1 = {'Fires': value} in every run")
    ap.add_argument("--out", default=str(Path(__file__).with_name("loss_grid.tsv")))
    args = ap.parse_args()

    lines = []
    for (a, b), w, ce, seed in itertools.product(CUTS_TVERSKY, CUTS_CE_WEIGHT, CE_WEIGHT, SEEDS):
        overrides = {
            "TVERSKY_PARAMS": {"1": [a, b]},
            "CLASS_WEIGHTS": [BACKGROUND_W, w, FIRES_W],
            "CE_WEIGHT": ce,
            "SEED": seed,
            "RESUME_CHECKPOINT": None,
        }
        if args.fires_f1_min is not None:
            overrides["VAL_MIN_F1"] = {"Fires": args.fires_f1_min}
        name = f"tv{a:g}-{b:g}_cw{w:g}_ce{ce:g}_s{seed}"
        lines.append(f"{name}\t{json.dumps(overrides)}")

    Path(args.out).write_text("\n".join(lines) + "\n", newline="\n")   # LF: read by bash on Linux
    print(f"{len(lines)} runs -> {args.out}")
    print(f"Submit:  sbatch --array=1-{len(lines)}%4 train_array.sbatch")


if __name__ == "__main__":
    main()
