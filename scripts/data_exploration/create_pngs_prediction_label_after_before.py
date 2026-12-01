"""
Standalone script (no QGIS required).

For every chip in label_png_dir, produces a 2x2 PNG:
  top-left     : prediction overlay on after RGB composite
  top-right    : label overlay on after RGB composite
  bottom-left  : after RGB composite
  bottom-right : before RGB composite

Paths and class definitions are loaded from ../AAA_Configs.py.
"""

import os
from PIL import Image
import numpy as np
import rasterio
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches

# --- CONFIGURATION ---
NODATA_HDF5 = 65535
BANDS = (8, 3, 2)  # 1-based band indices for RGB display: B8A, B4, B3 (NIR/Red/Green) in B2→B12 order

label_png_dir = r'C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\testing_data\label'
output_png_dir = r'C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\testing_data\examples_png'
os.makedirs(output_png_dir, exist_ok=True)

# --- LOAD AAA_Configs ---
working_dir = os.path.dirname(os.path.abspath(__file__))
Test_im_pathA, Test_im_pathB, Test_det_path = None, None, None
CLASS_REMAP, CLASS_NAMES, CLASS_COLORS = None, {}, {}
with open(os.path.join(os.path.dirname(working_dir), 'AAA_Configs.py'), encoding='utf-8') as f:
    exec(f.read())

def resolve_path(base_dir, relative_path):
    if relative_path.startswith('.'):
        return os.path.normpath(os.path.join(base_dir, relative_path))
    return relative_path

Test_im_pathA = resolve_path(working_dir, Test_im_pathA)
Test_im_pathB = resolve_path(working_dir, Test_im_pathB)
Test_det_path = resolve_path(working_dir, Test_det_path)

# --- HELPER FUNCTIONS ---

def read_rgb_stretched(tif_path, bands=BANDS, q_hi=98):
    """Read bands from a TIF and stretch each to [p2, p98], ignoring NODATA_HDF5."""
    with rasterio.open(tif_path) as src:
        channels = [src.read(b).astype(np.float64) for b in bands]

    def stretch(arr):
        valid = arr[arr != NODATA_HDF5]
        if valid.size == 0:
            return np.zeros_like(arr)
        lo, hi = np.percentile(valid, 2), np.percentile(valid, q_hi)
        return np.clip((arr - lo) / max(hi - lo, 1e-9), 0.0, 1.0)

    return np.dstack([stretch(c) for c in channels])


def make_class_overlay(arr):
    """Build an RGBA float32 overlay from a classified uint8 array using CLASS_COLORS."""
    h, w = arr.shape
    rgba = np.zeros((h, w, 4), dtype=np.float32)
    for class_id, color in CLASS_COLORS.items():
        if class_id == 0:
            continue  # background stays transparent
        mask = arr == class_id
        if not np.any(mask):
            continue
        rgba[mask, 0] = color[0] / 255.0
        rgba[mask, 1] = color[1] / 255.0
        rgba[mask, 2] = color[2] / 255.0
        rgba[mask, 3] = color[3] / 255.0 if len(color) > 3 else (220 / 255.0)
    return rgba


def overall_accuracy(pred_arr, label_arr):
    mask = label_arr != 0
    total = np.sum(mask)
    return np.sum((pred_arr == label_arr) & mask) / total * 100 if total > 0 else 0.0


def save_comparison_png(stem):
    after_path  = os.path.join(Test_im_pathB,  f"{stem}.tif")
    before_path = os.path.join(Test_im_pathA,  f"{stem}.tif")
    pred_path   = os.path.join(Test_det_path,  f"{stem}.tif")
    label_path  = os.path.join(label_png_dir,  f"{stem}.png")

    for p in (after_path, before_path, pred_path, label_path):
        if not os.path.exists(p):
            print(f"  [skip] missing: {p}")
            return

    after_rgb  = read_rgb_stretched(after_path)
    before_rgb = read_rgb_stretched(before_path)

    with rasterio.open(pred_path) as src:
        pred_arr = src.read(1)

    label_arr = np.array(Image.open(label_path))
    if CLASS_REMAP is not None:
        label_arr = CLASS_REMAP[label_arr].astype(np.uint8)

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
            color=[c / 255.0 for c in CLASS_COLORS[k][:3]],
            alpha=CLASS_COLORS[k][3] / 255.0 if len(CLASS_COLORS[k]) > 3 else 220 / 255.0,
            label=CLASS_NAMES[k],
        )
        for k in CLASS_NAMES if k != 0
    ]
    fig.legend(handles=legend_patches, loc='lower center', ncol=len(legend_patches),
               fontsize=9, frameon=True, bbox_to_anchor=(0.5, 0.0))
    plt.tight_layout(rect=[0, 0.04, 1, 0.97])
    plt.savefig(os.path.join(output_png_dir, f"{stem}.png"), dpi=150, bbox_inches='tight')
    plt.close(fig)


# --- EXECUTION ---
for _f in os.listdir(output_png_dir):
    if _f.endswith('.png'):
        os.remove(os.path.join(output_png_dir, _f))

label_files = sorted(f for f in os.listdir(label_png_dir) if f.endswith('.png'))
print(f"Creating PNGs for {len(label_files)} chips...")
for i, fname in enumerate(label_files, 1):
    stem = os.path.splitext(fname)[0]
    print(f"  [{i}/{len(label_files)}] {stem}")
    save_comparison_png(stem)

print(f"Done. Saved to {output_png_dir}")
