"""
make_long_grid.py — writes long_grid.tsv: the longer-training sweep for train_array.sbatch.

In the architecture sweep (make_arch_grid.py) every 150-epoch run from ImageNet
weights stayed 0.04-0.05 Cuts F1 below the current model, which was trained in
several resumed rounds. This sweep trains the three most promising networks for
NUM_EPOCHS_LONG epochs (cosine schedule over the whole run), otherwise as in
make_arch_grid.py: no early stopping, three seeds, best epoch must reach a Fires
F1 of FIRES_F1_MIN on validation.

Usage:
    python make_long_grid.py
Then submit from the code folder:
    sbatch --array=1-9%4 --export=ALL,GRID=sweeps/long_grid.tsv train_array.sbatch
"""

import itertools
import json
from pathlib import Path

# (run name prefix, ARCH, ENCODER, DECODER_ATTENTION); first = baseline
MODELS = [
    ("long_unet_b2",      "Unet", "efficientnet-b2", None),
    ("long_unet_b2_scse", "Unet", "efficientnet-b2", "scse"),
    ("long_unet_b4",      "Unet", "efficientnet-b4", None),
]
SEEDS = [42, 43, 44]
NUM_EPOCHS_LONG = 300
FIRES_F1_MIN = 0.9


def main():
    lines = []
    for (name, arch, encoder, attention), seed in itertools.product(MODELS, SEEDS):
        overrides = {
            "ARCH": arch,
            "ENCODER": encoder,
            "DECODER_ATTENTION": attention,
            "SEED": seed,
            "NUM_EPOCHS": NUM_EPOCHS_LONG,
            "RESUME_CHECKPOINT": None,
            "PATIENCE": None,
            "VAL_MIN_F1": {"Fires": FIRES_F1_MIN},
        }
        lines.append(f"{name}_s{seed}\t{json.dumps(overrides)}")

    out = Path(__file__).with_name("long_grid.tsv")
    out.write_text("\n".join(lines) + "\n", newline="\n")   # LF: read by bash on Linux
    print(f"{len(lines)} runs -> {out}")
    print(f"Submit:  sbatch --array=1-{len(lines)}%4 --export=ALL,GRID=sweeps/long_grid.tsv train_array.sbatch")


if __name__ == "__main__":
    main()
