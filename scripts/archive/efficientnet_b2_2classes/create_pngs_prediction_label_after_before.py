"""
create_pngs_prediction_label_after_before.py

For every chip in C.TEST_PATH_LB, runs the trained EfficientNet-B2 U-Net
(best_model.pth from C.CHECKPOINT_DIR) and produces a 2×2 PNG:
  top-left     : prediction overlay on after RGB
  top-right    : label overlay on after RGB
  bottom-left  : after RGB
  bottom-right : before RGB
"""

import os
import numpy as np
import torch
import rasterio
from PIL import Image
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches

import configs as C
from dataset import chip_to_tensor, _read_tif
from model import build_model


# ── Load model ────────────────────────────────────────────────────────────────
device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
model  = build_model(encoder_weights=None).to(device)
weights_path = os.path.join(C.CHECKPOINT_DIR, "best_model.pth")
model.load_state_dict(torch.load(weights_path, map_location=device))
model.eval()
print(f"Loaded weights from {weights_path}")
print(f"Device: {device}")


# ── Helpers ───────────────────────────────────────────────────────────────────

def read_rgb_stretched(tif_path, bands=C.DISPLAY_BANDS):
    """Read bands from a TIF and per-band [p2, p98] stretch → float [0,1] HWC."""
    with rasterio.open(tif_path) as src:
        channels = [src.read(b).astype(np.float64) for b in bands]

    def stretch(arr):
        valid = arr[arr != C.NODATA_UINT16]
        if valid.size == 0:
            return np.zeros_like(arr)
        lo, hi = np.percentile(valid, 2), np.percentile(valid, 98)
        return np.clip((arr - lo) / max(hi - lo, 1e-9), 0.0, 1.0)

    return np.dstack([stretch(c) for c in channels])


def run_inference(before_path, after_path):
    """Return (H, W) int64 prediction array."""
    img_before = chip_to_tensor(_read_tif(before_path)).unsqueeze(0).to(device)  # (1,10,H,W)
    img_after  = chip_to_tensor(_read_tif(after_path)).unsqueeze(0).to(device)   # (1,10,H,W)
    x = torch.cat([img_before, img_after], dim=1)                                # (1,20,H,W)
    with torch.no_grad():
        logits = model(x)
        probs  = torch.softmax(logits, dim=1)
        preds  = logits.argmax(dim=1)
        if C.CUTS_THRESHOLD is not None:
            preds = torch.where(
                probs[:, 1] > C.CUTS_THRESHOLD,
                torch.ones_like(preds),
                preds,
            )
    return preds[0].cpu().numpy()


def make_class_overlay(arr):
    """RGBA float32 overlay from a classified (H,W) uint8 array."""
    h, w = arr.shape
    rgba = np.zeros((h, w, 4), dtype=np.float32)
    for class_id, color in C.CLASS_COLORS.items():
        if class_id == 0:
            continue
        mask = arr == class_id
        if not np.any(mask):
            continue
        rgba[mask, 0] = color[0] / 255.0
        rgba[mask, 1] = color[1] / 255.0
        rgba[mask, 2] = color[2] / 255.0
        rgba[mask, 3] = color[3] / 255.0 if len(color) > 3 else (220 / 255.0)
    return rgba


def overall_accuracy(pred_arr, label_arr):
    mask  = label_arr != 0
    total = np.sum(mask)
    return np.sum((pred_arr == label_arr) & mask) / total * 100 if total > 0 else 0.0


def save_comparison_png(stem):
    before_path = os.path.join(C.TEST_PATH_A,  f"{stem}.tif")
    after_path  = os.path.join(C.TEST_PATH_B,  f"{stem}.tif")
    label_path  = os.path.join(C.TEST_PATH_LB, f"{stem}.png")

    for p in (before_path, after_path, label_path):
        if not os.path.exists(p):
            print(f"  [skip] missing: {p}")
            return

    after_rgb  = read_rgb_stretched(after_path)
    before_rgb = read_rgb_stretched(before_path)
    pred_arr   = run_inference(before_path, after_path)

    remap     = np.array(C.CLASS_REMAP, dtype=np.uint8)
    label_arr = np.array(Image.open(label_path), dtype=np.uint8)
    label_arr = remap[np.clip(label_arr, 0, len(remap) - 1)]

    acc = overall_accuracy(pred_arr, label_arr)

    fig, axes = plt.subplots(2, 2, figsize=(12, 12))
    fig.suptitle(stem, fontsize=10, fontweight='bold')

    panels = [
        (axes[0, 0], after_rgb,  make_class_overlay(pred_arr),  f'Prediction  (acc {acc:.1f} %)'),
        (axes[0, 1], after_rgb,  make_class_overlay(label_arr), 'Label'),
        (axes[1, 0], after_rgb,  None,                          'After'),
        (axes[1, 1], before_rgb, None,                          'Before'),
    ]
    for ax, rgb, overlay, title in panels:
        ax.imshow(rgb)
        if overlay is not None:
            ax.imshow(overlay)
        ax.set_title(title, fontsize=9)
        ax.axis('off')

    legend_patches = [
        mpatches.Patch(
            color=[c / 255.0 for c in C.CLASS_COLORS[k][:3]],
            alpha=C.CLASS_COLORS[k][3] / 255.0 if len(C.CLASS_COLORS[k]) > 3 else 220 / 255.0,
            label=C.CLASS_NAMES[k],
        )
        for k in C.CLASS_NAMES if k != 0
    ]
    fig.legend(handles=legend_patches, loc='lower center', ncol=len(legend_patches),
               fontsize=9, frameon=True, bbox_to_anchor=(0.5, 0.0))
    plt.tight_layout(rect=[0, 0.04, 1, 0.97])
    plt.savefig(os.path.join(C.EXAMPLES_DIR, f"{stem}.png"), dpi=150, bbox_inches='tight')
    plt.close(fig)


# ── Main ──────────────────────────────────────────────────────────────────────
os.makedirs(C.EXAMPLES_DIR, exist_ok=True)
for _f in os.listdir(C.EXAMPLES_DIR):
    if _f.endswith('.png'):
        os.remove(os.path.join(C.EXAMPLES_DIR, _f))

label_files = sorted(f for f in os.listdir(C.TEST_PATH_LB) if f.endswith('.png'))
print(f"Creating PNGs for {len(label_files)} chips...")
for i, fname in enumerate(label_files, 1):
    stem = os.path.splitext(fname)[0]
    print(f"  [{i}/{len(label_files)}] {stem}")
    save_comparison_png(stem)

print(f"Done. Saved to {C.EXAMPLES_DIR}")
