import os
import sys
import numpy as np
from PIL import Image
from skimage.measure import label as connected_components
from sklearn.metrics import classification_report
import pandas as pd
import rasterio
import rasterio.features
import geopandas as gpd
from shapely.geometry import box as shapely_box

# Allow importing AAA_Configs from the parent scripts/ directory
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import AAA_Configs

# Define paths
label_dir = r'C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\testing_data\label'
pred_dir  = r'C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\testing_data\predictions'

# Optional spatial mask: only pixels inside this polygon are compared.
# Set to None to use all pixels. <<<<  It takes much longer to run with this mask
SPATIAL_MASK_PATH = None #r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\DGT_mask_dissolve\DGT_Mask_dissolve.gpkg"

NUM_CLASSES  = AAA_Configs.NUM_CLASSES
CLASS_NAMES  = AAA_Configs.CLASS_NAMES          # {new_id: name}
NON_BG_CLASSES = list(range(1, NUM_CLASSES))

PATCH_MIN_SIZE = 25  # patches smaller than this (in pixels) are ignored in patch-level metrics

# ── Load spatial mask once ────────────────────────────────────────────────────
if SPATIAL_MASK_PATH is not None:
    _mask_gdf = gpd.read_file(SPATIAL_MASK_PATH)
    # Reproject to chip CRS once here (chips are all EPSG:32629)
    _CHIP_CRS = "EPSG:32629"
    if _mask_gdf.crs.to_epsg() != 32629:
        _mask_gdf = _mask_gdf.to_crs(_CHIP_CRS)
        print(f"Spatial mask reprojected to {_CHIP_CRS}")
    _ = _mask_gdf.sindex   # build spatial index once at load time
    print(f"Spatial mask loaded: {len(_mask_gdf)} feature(s) from {SPATIAL_MASK_PATH}")
else:
    _mask_gdf = None

# ── Accumulators ──────────────────────────────────────────────────────────────
results           = []
label_accumulated = np.array([])
pred_accumulated  = np.array([])

# patch_matrix[true_c, pred_c]:
#   number of label patches of class true_c whose dominant predicted class is pred_c
#   pred_c == 0  →  patch was entirely missed (no non-bg prediction inside it)
patch_matrix = np.zeros((NUM_CLASSES, NUM_CLASSES), dtype=int)

# false_alarms[pred_c]:  prediction patches of class pred_c with no label-patch overlap
# total_pred_patches[pred_c]: total prediction patches of class pred_c (for the FA rate)
false_alarms       = np.zeros(NUM_CLASSES, dtype=int)
total_pred_patches = np.zeros(NUM_CLASSES, dtype=int)


def get_patches(arr, cls, min_size=1):
    """Return boolean masks for connected components of `cls`, skipping those smaller than min_size."""
    binary = (arr == cls)
    if not binary.any():
        return []
    labeled, n = connected_components(binary, connectivity=2, return_num=True)
    return [m for i in range(1, n + 1) if (m := labeled == i).sum() >= min_size]


def make_chip_spatial_mask(pred_tif_path, mask_gdf):
    """Rasterize mask_gdf onto the grid of pred_tif_path; return a bool (H, W) array."""
    with rasterio.open(pred_tif_path) as src:
        chip_transform = src.transform
        chip_h, chip_w = src.height, src.width

    # Use spatial index to find candidate features, then exact intersect check
    chip_bounds = rasterio.transform.array_bounds(chip_h, chip_w, chip_transform)
    chip_box    = shapely_box(*chip_bounds)
    candidates  = mask_gdf.iloc[list(mask_gdf.sindex.intersection(chip_bounds))]
    clipped     = candidates[candidates.geometry.intersects(chip_box)]
    if clipped.empty:
        return np.zeros((chip_h, chip_w), dtype=bool)

    burned = rasterio.features.rasterize(
        clipped.geometry,
        out_shape=(chip_h, chip_w),
        transform=chip_transform,
        fill=0,
        default_value=1,
        dtype=np.uint8,
    )
    return burned.astype(bool)


filenames = sorted(os.path.splitext(f)[0] for f in os.listdir(label_dir) if f.endswith('.png'))
n_total   = len(filenames)
n_matched = 0

for idx, name in enumerate(filenames, 1):
    label_path = os.path.join(label_dir, f"{name}.png")
    pred_path  = os.path.join(pred_dir,  f"{name}.tif")
    if not os.path.exists(pred_path):
        continue
    n_matched += 1
    print(f"[{idx}/{n_total}] {name}", flush=True)

    label_arr = np.array(Image.open(label_path))
    pred_arr  = np.array(Image.open(pred_path))

    # Remap labels to the grouped class space if a grouping is active.
    # Guard against NoData (255) which is out of bounds for CLASS_REMAP.
    if AAA_Configs.CLASS_REMAP is not None:
        nodata_label = label_arr == 255
        label_arr = AAA_Configs.CLASS_REMAP[np.where(nodata_label, 0, label_arr)].astype(np.uint8)
        label_arr[nodata_label] = 255

    # Per-chip spatial mask (None when SPATIAL_MASK_PATH is None)
    chip_spatial_mask = make_chip_spatial_mask(pred_path, _mask_gdf) if _mask_gdf is not None else None

    # ── Patch-level: label patches ────────────────────────────────────────────
    # Build valid_pixels in the same pass: background always included; non-bg
    # pixels only if they belong to a label patch >= PATCH_MIN_SIZE.
    valid_pixels = (label_arr == 0)
    for true_c in NON_BG_CLASSES:
        for patch_mask in get_patches(label_arr, true_c, min_size=PATCH_MIN_SIZE):
            # Restrict patch to spatial mask when active
            effective_patch = (patch_mask & chip_spatial_mask) if chip_spatial_mask is not None else patch_mask
            if not effective_patch.any():
                continue  # patch entirely outside spatial mask — skip
            valid_pixels |= patch_mask
            pred_pixels = pred_arr[effective_patch]
            pred_nonbg  = pred_pixels[(pred_pixels != 0) & (pred_pixels != 255)]
            if len(pred_nonbg) == 0:
                dominant_pred = 0  # entirely missed
            else:
                counts        = np.bincount(pred_nonbg, minlength=NUM_CLASSES)
                dominant_pred = int(np.argmax(counts))
            patch_matrix[true_c, dominant_pred] += 1

    # ── Patch-level: flag prediction patches with no label-patch overlap ──────
    for pred_c in NON_BG_CLASSES:
        for patch_mask in get_patches(pred_arr, pred_c, min_size=PATCH_MIN_SIZE):
            # Skip prediction patches entirely outside spatial mask
            if chip_spatial_mask is not None and not np.any(chip_spatial_mask & patch_mask):
                continue
            total_pred_patches[pred_c] += 1
            if not np.any(label_arr[patch_mask] != 0):
                false_alarms[pred_c] += 1

    # ── Apply spatial mask to valid_pixels ────────────────────────────────────
    if chip_spatial_mask is not None:
        valid_pixels &= chip_spatial_mask

    # ── Pixel-level accumulation (small label patches excluded) ───────────────
    label_accumulated = np.concatenate((label_accumulated, label_arr[valid_pixels]))
    pred_accumulated  = np.concatenate((pred_accumulated,  pred_arr[valid_pixels]))

    mask = (label_arr != 0) & valid_pixels
    total_non_bg = int(np.sum(mask))
    accuracy = (float(np.sum((label_arr == pred_arr) & mask)) / total_non_bg * 100
                if total_non_bg > 0 else 0.0)
    results.append({'filename': name, 'accuracy': accuracy, 'non_zero_pixels': total_non_bg})


# ── Pixel-level classification report ────────────────────────────────────────
print(f"Labels found: {len(filenames)}   Matching predictions: {n_matched}")
if n_matched == 0:
    print(f"[Error] No prediction .tif found in:\n  {pred_dir}")
    print(f"  Expected filenames like: {filenames[0]}.tif" if filenames else "  (label directory is also empty)")
    raise SystemExit(1)

print("=" * 60)
print(f"PIXEL-LEVEL CLASSIFICATION REPORT  (label patches < {PATCH_MIN_SIZE} px excluded)")
if SPATIAL_MASK_PATH is not None:
    print(f"  Spatial mask applied: {os.path.basename(SPATIAL_MASK_PATH)}")
print("=" * 60)
if label_accumulated.size == 0:
    print("[Warning] No valid pixels accumulated — all chips may be entirely NoData or background.")
else:
    print(classification_report(
        label_accumulated, pred_accumulated,
        labels=list(range(NUM_CLASSES)),
        target_names=[CLASS_NAMES[i] for i in range(NUM_CLASSES)],
        zero_division=0))

# ── Patch-level confusion matrix ─────────────────────────────────────────────
print("=" * 60)
print("PATCH-LEVEL CONFUSION MATRIX")
print("Rows = true label class | Cols = dominant predicted class")
print("'missed' col = label patch has no non-bg prediction overlap")
print("=" * 60)

col_labels = {**{0: 'missed'}, **{c: CLASS_NAMES[c] for c in NON_BG_CLASSES}}
row_labels  = [CLASS_NAMES[c] for c in NON_BG_CLASSES]
col_display = [col_labels[c] for c in range(NUM_CLASSES)]

df = pd.DataFrame(
    patch_matrix[1:, :],   # rows 1..N (skip unused row 0)
    index=row_labels,
    columns=col_display,
)
df['total'] = df.sum(axis=1)
df['patch_recall'] = [
    patch_matrix[c, c] / patch_matrix[c, :].sum()
    if patch_matrix[c, :].sum() > 0 else 0.0
    for c in NON_BG_CLASSES
]
print(df.to_string(float_format=lambda x: f"{x:.2f}"))

# ── False-alarm patches ───────────────────────────────────────────────────────
print()
print("=" * 60)
print("FALSE-ALARM PATCHES  (prediction patches with no label overlap)")
print("=" * 60)
for c in NON_BG_CLASSES:
    fa    = false_alarms[c]
    total = total_pred_patches[c]
    pct   = 100.0 * fa / total if total > 0 else 0.0
    print(f"  {CLASS_NAMES[c]:12s}: {fa:5d} / {total:5d} pred patches are false alarms  ({pct:.1f}%)")

# ── Per-chip pixel accuracy sorted ───────────────────────────────────────────
sorted_results = sorted(results, key=lambda x: x['accuracy'], reverse=True)

if False:
    print(f"\n{'Filename':<25} | {'Accuracy (%)':<15} | {'Non-Zero Pixels':<15}")
    print("-" * 60)
    for item in sorted_results:
        print(f"{item['filename']:<25} | {item['accuracy']:>11.2f}% | {item['non_zero_pixels']:>15}")
