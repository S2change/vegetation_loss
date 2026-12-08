"""
make_arch_grid.py — writes arch_grid.tsv: the model-architecture sweep for train_array.sbatch.

Compares larger networks with the U-Net / EfficientNet-B2 baseline, all trained
the same way: current loss settings in configs.py, all NUM_EPOCHS epochs (no
early stopping), from ImageNet weights, three seeds each. The best epoch must
reach a Fires F1 of FIRES_F1_MIN on validation, so a model can't be selected at
an epoch where Fires is poorly detected.

Every candidate fits the deployment limit (5 GB CPU memory): measured on CPU with
20 × 256 × 256 inputs, peak RAM at batch 16 is 1.2-1.6 GB.

Usage:
    python make_arch_grid.py
Then submit from the code folder:
    sbatch --array=1-15%4 --export=ALL,GRID=sweeps/arch_grid.tsv train_array.sbatch
"""

import itertools
import json
from pathlib import Path

# (run name prefix, ARCH, ENCODER, DECODER_ATTENTION); first = baseline
MODELS = [
    ("unet_b2",      "Unet",         "efficientnet-b2", None),
    ("unet_b2_scse", "Unet",         "efficientnet-b2", "scse"),
    ("unet_b3",      "Unet",         "efficientnet-b3", None),
    ("unet_b4",      "Unet",         "efficientnet-b4", None),
    ("unetpp_b2",    "UnetPlusPlus", "efficientnet-b2", None),
]
SEEDS = [42, 43, 44]
FIRES_F1_MIN = 0.9


def main():
    lines = []
    for (name, arch, encoder, attention), seed in itertools.product(MODELS, SEEDS):
        overrides = {
            "ARCH": arch,
            "ENCODER": encoder,
            "DECODER_ATTENTION": attention,
            "SEED": seed,
            "RESUME_CHECKPOINT": None,
            "PATIENCE": None,
            "VAL_MIN_F1": {"Fires": FIRES_F1_MIN},
        }
        lines.append(f"{name}_s{seed}\t{json.dumps(overrides)}")

    out = Path(__file__).with_name("arch_grid.tsv")
    out.write_text("\n".join(lines) + "\n", newline="\n")   # LF: read by bash on Linux
    print(f"{len(lines)} runs -> {out}")
    print(f"Submit:  sbatch --array=1-{len(lines)}%4 --export=ALL,GRID=sweeps/arch_grid.tsv train_array.sbatch")


if __name__ == "__main__":
    main()
