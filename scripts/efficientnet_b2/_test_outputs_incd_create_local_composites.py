"""
test_outputs_incd_create_local_composites.py

Creates local before/after time composites from the HDF5 file and saves them
to LOCAL_COMPOSITE_DIR using the same filenames as the HPC cluster composites
in COMPOSITE_DIR, so the two sets can be compared directly.

For each pair <stem>_before.tif / <stem>_after.tif in COMPOSITE_DIR:
  - The date D is parsed from the stem (YYYY-MM-DD).
  - The spatial extent is taken from the GeoTIFF bounding box.
  - Pixels are read from the HDF5 file and composited as follows:

    Before: scan timestamps D' < D from closest to D outwards.
            Fill each pixel with the first valid (non-NODATA) value found.
            Stop searching when D' < D - MAX_DAYS.

    After:  scan timestamps D' > D from closest to D outwards.
            Same fill rule. Stop when D' > D + MAX_DAYS.

  - Pixels that cannot be filled remain NODATA (65535).
  - Output GeoTIFFs have exactly the same CRS, transform, and size as the
    corresponding input GeoTIFF from COMPOSITE_DIR.

HDF5 structure assumed:
    values  : (N_time, N_bands, N_pixels)  uint16
    xs_new  : (N_pixels,)                  float  – easting  (EPSG:32629)
    ys_new  : (N_pixels,)                  float  – northing (EPSG:32629)
    ts      : (N_time,)                    int    – ordinal dates

Usage:
    python test_outputs_incd_create_local_composites.py
"""

import re
from datetime import date
from pathlib import Path

import h5py
import numpy as np
import rasterio
from rasterio.transform import rowcol as tf_rowcol

# ── Paths ─────────────────────────────────────────────────────────────────────
HDF5_PATH         = Path(r"H:\outputs_ROI\hdf5\T29TPE\hdf5\T29TPE.h5")
COMPOSITE_DIR     = Path(r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\outputs_incd\composite_tifs")
LOCAL_COMPOSITE_DIR = Path(r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\outputs_incd\local_composites_tifs")

# ── Parameters ────────────────────────────────────────────────────────────────
NODATA   = np.uint16(65535)
MAX_DAYS = 45
DATE_RE  = re.compile(r'\d{4}-\d{2}-\d{2}')

# Name of the spectral dataset in the HDF5 file (shape: time × bands × pixels)
HDF5_VALUES_KEY = 'values'


# ── Helpers ───────────────────────────────────────────────────────────────────

def inspect_hdf5(path):
    """Print all datasets in the HDF5 file for verification."""
    print(f"HDF5 structure of {path}:")
    with h5py.File(path, 'r') as f:
        def _visit(name, obj):
            if isinstance(obj, h5py.Dataset):
                attrs = dict(obj.attrs)
                print(f"  {name:<25} shape={str(obj.shape):<30} dtype={obj.dtype}"
                      + (f"  attrs={attrs}" if attrs else ""))
        f.visititems(_visit)
    print()


def _spatial_subset(xs, ys, bounds):
    """Return sorted pixel indices whose coordinates fall inside bounds."""
    x_min, y_min, x_max, y_max = bounds
    idx = np.where(
        (xs >= x_min) & (xs <= x_max) &
        (ys >= y_min) & (ys <= y_max)
    )[0]
    return np.sort(idx)


def _load_subset(ds, t_idx, subset_idx):
    """Load (n_bands, n_subset) for one timestamp using a single contiguous read.

    Uses the min–max range as one HDF5 read then subsets in NumPy, which is
    faster than h5py fancy indexing on large non-contiguous pixel lists.
    """
    i_lo, i_hi = int(subset_idx[0]), int(subset_idx[-1]) + 1
    local_idx = subset_idx - i_lo
    block = ds[t_idx, :, i_lo:i_hi]   # (n_bands, i_hi-i_lo)
    return block[:, local_idx]         # (n_bands, n_subset)


def build_composite(f, ts_all, subset_idx, date_ordinal, direction):
    """Fill a composite by scanning timestamps closest to date_ordinal first.

    Parameters
    ----------
    f            : open h5py.File
    ts_all       : (N_time,) int array of ordinal dates
    subset_idx   : sorted pixel indices (output of _spatial_subset)
    date_ordinal : int
    direction    : 'before' or 'after'

    Returns
    -------
    composite : (n_bands, n_subset) uint16 array, NODATA where unfilled
    """
    ds = f[HDF5_VALUES_KEY]
    n_bands  = ds.shape[1]
    n_subset = len(subset_idx)

    composite  = np.full((n_bands, n_subset), NODATA, dtype=np.uint16)
    needs_fill = np.ones(n_subset, dtype=bool)

    if direction == 'before':
        lo      = date_ordinal - MAX_DAYS
        cand    = np.where((ts_all < date_ordinal) & (ts_all >= lo))[0]
        ordered = cand[np.argsort(-ts_all[cand])]   # descending → closest first
    else:
        hi      = date_ordinal + MAX_DAYS
        cand    = np.where((ts_all > date_ordinal) & (ts_all <= hi))[0]
        ordered = cand[np.argsort(ts_all[cand])]    # ascending → closest first

    for t_idx in ordered:
        if not needs_fill.any():
            break
        data = _load_subset(ds, int(t_idx), subset_idx)   # (n_bands, n_subset)
        b0   = data[0]                                     # first band for nodata check
        fill = (b0 != NODATA) & needs_fill
        if fill.any():
            composite[:, fill] = data[:, fill]
            needs_fill[fill]   = False

    remaining = int(needs_fill.sum())
    if remaining:
        print(f"      {remaining:,} pixel(s) could not be filled (no valid obs within {MAX_DAYS} days)")

    return composite


def write_composite(composite, subset_xs, subset_ys, ref_path, out_path):
    """Map flat pixel array to the reference GeoTIFF grid and save."""
    with rasterio.open(ref_path) as ref:
        transform = ref.transform
        crs       = ref.crs
        height    = ref.height
        width     = ref.width

    n_bands = composite.shape[0]
    grid    = np.full((n_bands, height, width), NODATA, dtype=np.uint16)

    rows, cols = tf_rowcol(transform, subset_xs, subset_ys)
    rows = np.asarray(rows)
    cols = np.asarray(cols)

    in_bounds = (rows >= 0) & (rows < height) & (cols >= 0) & (cols < width)
    if not in_bounds.all():
        print(f"      {(~in_bounds).sum():,} pixel(s) fell outside the grid bounds")

    r, c = rows[in_bounds], cols[in_bounds]
    grid[:, r, c] = composite[:, in_bounds]

    out_path.parent.mkdir(parents=True, exist_ok=True)
    meta = {
        'driver': 'GTiff', 'dtype': 'uint16', 'nodata': int(NODATA),
        'width': width, 'height': height, 'count': n_bands,
        'crs': crs, 'transform': transform, 'compress': 'lzw',
    }
    with rasterio.open(out_path, 'w', **meta) as dst:
        dst.write(grid)


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    LOCAL_COMPOSITE_DIR.mkdir(parents=True, exist_ok=True)

    inspect_hdf5(HDF5_PATH)

    print(f"Loading spatial index from HDF5...")
    with h5py.File(HDF5_PATH, 'r') as f:
        xs_all = f['xs_new'][:].astype(np.float64)
        ys_all = f['ys_new'][:].astype(np.float64)
        ts_all = f['ts'][:].astype(int)
        n_bands = f[HDF5_VALUES_KEY].shape[1]
    print(f"  {len(xs_all):,} pixels | {len(ts_all)} timestamps | {n_bands} bands\n")

    before_files = sorted(COMPOSITE_DIR.glob("*_before.tif"))
    print(f"Found {len(before_files)} composite pair(s) in {COMPOSITE_DIR}\n")

    for before_path in before_files:
        after_path = before_path.with_name(
            before_path.name.replace("_before.tif", "_after.tif")
        )
        if not after_path.exists():
            print(f"  [skip] missing after file for {before_path.name}")
            continue

        stem = before_path.stem.replace("_before", "")
        m    = DATE_RE.search(stem)
        if not m:
            print(f"  [skip] no YYYY-MM-DD date in {before_path.name}")
            continue

        date_ordinal = date.fromisoformat(m.group()).toordinal()
        print(f"  {stem}  (D = {m.group()})")

        with rasterio.open(before_path) as ref:
            bounds = ref.bounds   # left, bottom, right, top

        subset_idx = _spatial_subset(xs_all, ys_all,
                                     (bounds.left, bounds.bottom,
                                      bounds.right, bounds.top))
        if len(subset_idx) == 0:
            print(f"    [Warning] no HDF5 pixels found in spatial extent — skipping.")
            continue

        print(f"    {len(subset_idx):,} pixels in extent")
        subset_xs = xs_all[subset_idx]
        subset_ys = ys_all[subset_idx]

        with h5py.File(HDF5_PATH, 'r') as f:
            print(f"    building before composite ...")
            before_comp = build_composite(f, ts_all, subset_idx, date_ordinal, 'before')
            print(f"    building after  composite ...")
            after_comp  = build_composite(f, ts_all, subset_idx, date_ordinal, 'after')

        out_before = LOCAL_COMPOSITE_DIR / before_path.name
        out_after  = LOCAL_COMPOSITE_DIR / after_path.name
        write_composite(before_comp, subset_xs, subset_ys, before_path, out_before)
        write_composite(after_comp,  subset_xs, subset_ys, after_path,  out_after)
        print(f"    → {out_before.name}  +  {out_after.name}\n")

    print(f"Done. Output: {LOCAL_COMPOSITE_DIR}")


if __name__ == "__main__":
    main()
