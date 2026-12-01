"""
create_out_dgt_mask_empty_vchips_from_hdf5_bboxes_and_dates.py

Creates synthetic vchip triplets (before, after, mask) for given bounding boxes
and dates, reading spectral data from an HDF5 file.

For each combination of date D and bounding box E:
  - A "before" composite is built from timestamps D' in (D-MAX_DAYS, D),
    scanning closest-first and filling pixels with the first valid observation.
  - An "after"  composite is built from timestamps D' in (D, D+MAX_DAYS).
  - A "mask" GeoTIFF is written with 0 everywhere (background), except pixels
    where before or after has NoData (65535) in the first band → set to 255,
    and pixels in the bbox with no HDF5 spatial coverage → also set to 255.

The mask represents "no known change event at this location", making these
vchips suitable as additional background (negative) training samples.

Output filenames  (cx, cy = integer centroid of bbox; date as yyyymmdd):
  source_rasters/vchip_out_{cx}_{cy}_{yyyymmdd}_before.tif  — 11-band int32
  source_rasters/vchip_out_{cx}_{cy}_{yyyymmdd}_after.tif   — 11-band int32
  mask_rasters/vchip_out_{cx}_{cy}_{yyyymmdd}_mask.tif      —  1-band uint8

Band layout of source GeoTIFFs (matches vchips_v2_10bands_jun_2026 convention):
  Bands 1-10: spectral data in descending wavelength order
              (B12, B11, B8A, B8, B7, B6, B5, B4, B3, B2)
  Band 11:    image date as yyyymmdd integer (e.g. 20230616);
              65535 where the pixel is NoData

Note: dtype is int32 so that yyyymmdd values (e.g. 20230616 > uint16 max of
65535) fit in band 11. Spectral values remain in the range 0-65535, so
vchips_to_chips.py and dataset.py process them correctly. NoData sentinel: 65535.

HDF5 structure assumed (same as _test_outputs_incd_create_local_composites.py):
    values  : (N_time, N_bands, N_pixels)  uint16 — bands in B2,...,B12 order
    xs_new  : (N_pixels,)                  float  — easting  (EPSG:32629)
    ys_new  : (N_pixels,)                  float  — northing (EPSG:32629)
    ts      : (N_time,)                    int    — ordinal dates

Usage:
    Fill in BBOXES, DATES, and HDF5_PATH below, then run:
        python create_out_dgt_mask_empty_vchips_from_hdf5_bboxes_and_dates.py
"""

from datetime import date
from pathlib import Path

import h5py
import numpy as np
import rasterio
from rasterio.crs import CRS
from rasterio.transform import from_origin, rowcol as tf_rowcol

# ── User configuration ────────────────────────────────────────────────────────

BBOXES = [
    # Each entry: (xmin, ymin, xmax, ymax) in EPSG:32629 metres
    # Example (4 km × 4 km tile):
    # (650000, 4500000, 654000, 4504000),
    (529163.642,4445657.836, 533253.473,4449537.161),
    (532667.063,4447447.137, 537102.726,4451431.716),
    (538455.979,4449522.125, 542500.702,4453416.487),
    (542590.919,4450499.475, 547447.594,4455356.149),
    (513556.124,4439147.186,517691.063,4443206.945)
]

'''
T29TPE: (Penamacor)
    (646360.147,4411044.511, 649890.377,4415315.228),
    (644465.878,4404776.201,648409.402,4407789.812),
    (624946.291,4443712.051,  628631.506,4447466.149), 
    (636070.819,4461139.331, 640066.006,4464204.604),
    (624946.291,4445020.819, 629630.303,4449911.479),
    (627210.804,4408581.961, 633134.701,4411475.027),
    (663236.367,4401418.177, 668471.439,4404655.656)

T29SNB (Monchique)
    (566092.413,4161925.788,571595.642,4166466.704),
    (565611.256,4171639.137, 570422.822,4176631.137),
    (571114.485,4178525.692, 576226.774,4183547.764),
    (574302.148,4175187.668, 579474.582,4180510.463),
    (578903.208,4179638.366, 584286.148,4185073.113),
    (577670.244,4172541.306, 582542.678,4177623.523),
    (582993.039,4180029.306, 588015.112,4183758.270),
    (591052.413,4169353.643, 596315.063,4173804.342)

T29TNE
    (529163.642,4445657.836, 533253.473,4449537.161),
    (532667.063,4447447.137, 537102.726,4451431.716),
    (538455.979,4449522.125, 542500.702,4453416.487),
    (542590.919,4450499.475, 547447.594,4455356.149),
    (513556.124,4439147.186,517691.063,4443206.945)
    
'''

DATES = [
    # Each entry: "YYYY-MM-DD"
    # Example:
    # "2023-06-16",
    "2023-02-15","2023-04-15", "2023-06-15", "2023-07-15", "2023-09-30", "2023-11-30" 
]

HDF5_PATH = Path(r"H:\outputs_ROI\hdf5\T29TPE\hdf5\T29TPE.h5")
HDF5_PATH = Path(r"H:\outputs_ROI\hdf5\T29SNB\hdf5\T29SNB.h5")
HDF5_PATH = Path(r"H:\outputs_ROI\hdf5\T29TNE\hdf5\T29TNE.h5")

OUTPUT_ROOT = Path(
    r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5"
    r"\vchips_out_dgt_mask_10bands_jun_2026"
)
SOURCE_DIR = OUTPUT_ROOT / "source_rasters"
MASK_DIR   = OUTPUT_ROOT / "mask_rasters"

# ── Constants ─────────────────────────────────────────────────────────────────

NODATA    = np.int32(65535)   # spectral NoData and date-band sentinel
NODATA_U8 = np.uint8(255)     # mask NoData / label ignore index
MAX_DAYS  = 45
CRS_EPSG  = 32629

HDF5_VALUES_KEY = 'values'

# Band names in descending wavelength order (B12 first), matching vchips_v2
BAND_NAMES = ('B12', 'B11', 'B8A', 'B8', 'B7', 'B6', 'B5', 'B4', 'B3', 'B2')


# ── HDF5 helpers (same logic as _test_outputs_incd_create_local_composites.py) ─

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

    Uses the min-max range as one HDF5 read then subsets in NumPy, which is
    faster than h5py fancy indexing on large non-contiguous pixel lists.
    """
    i_lo, i_hi = int(subset_idx[0]), int(subset_idx[-1]) + 1
    local_idx  = subset_idx - i_lo
    block = ds[t_idx, :, i_lo:i_hi]   # (n_bands, range_len)
    return block[:, local_idx]         # (n_bands, n_subset)


def build_composite(f, ts_all, subset_idx, date_ordinal, direction):
    """Fill a composite by scanning timestamps closest to date_ordinal first.

    Parameters
    ----------
    f            : open h5py.File
    ts_all       : (N_time,) int array of ordinal dates
    subset_idx   : sorted pixel indices within the spatial subset
    date_ordinal : int — ordinal of change date D
    direction    : 'before' or 'after'

    Returns
    -------
    composite : (n_bands, n_subset) int32 array; NODATA (65535) where unfilled
    """
    ds       = f[HDF5_VALUES_KEY]
    n_bands  = ds.shape[1]
    n_subset = len(subset_idx)

    composite  = np.full((n_bands, n_subset), int(NODATA), dtype=np.int32)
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
        data = _load_subset(ds, int(t_idx), subset_idx).astype(np.int32)
        fill = (data[0] != int(NODATA)) & needs_fill
        if fill.any():
            composite[:, fill] = data[:, fill]
            needs_fill[fill]   = False

    remaining = int(needs_fill.sum())
    if remaining:
        print(f"      {remaining:,} pixel(s) could not be filled "
              f"(no valid obs within {MAX_DAYS} days)")
    return composite


# ── Geometry helpers ──────────────────────────────────────────────────────────

def _estimate_resolution(xs_all, ys_all):
    """Estimate pixel spacing from a sample of the HDF5 coordinate arrays.

    Returns (res_x, res_y) in the same units as xs_new/ys_new (metres for
    EPSG:32629). Falls back to 10.0 m if fewer than 2 unique values are found.
    """
    n_sample = min(50_000, len(xs_all))
    sample_x = np.sort(np.unique(xs_all[:n_sample]))
    sample_y = np.sort(np.unique(ys_all[:n_sample]))

    pos_x = np.diff(sample_x)
    pos_y = np.diff(sample_y)

    res_x = float(pos_x[pos_x > 0].min()) if pos_x[pos_x > 0].size > 0 else 10.0
    res_y = float(pos_y[pos_y > 0].min()) if pos_y[pos_y > 0].size > 0 else 10.0
    return res_x, res_y


def _grid_geometry(bbox, res_x, res_y):
    """Return (transform, width, height) for a GeoTIFF covering bbox exactly."""
    x_min, y_min, x_max, y_max = bbox
    transform = from_origin(x_min, y_max, res_x, res_y)
    width     = max(1, round((x_max - x_min) / res_x))
    height    = max(1, round((y_max - y_min) / res_y))
    return transform, width, height


# ── Output writers ────────────────────────────────────────────────────────────

def write_source_vchip(composite_b2_to_b12, subset_xs, subset_ys,
                       bbox, res_x, res_y, date_yyyymmdd, out_path):
    """Write an 11-band int32 source vchip GeoTIFF.

    Bands 1-10: spectral data reversed to B12,...,B2 descending order.
    Band 11:    yyyymmdd date integer; NODATA (65535) where spectral is NoData.

    Parameters
    ----------
    composite_b2_to_b12 : (10, n_subset) int32 — HDF5 band order B2,...,B12
    date_yyyymmdd       : int, e.g. 20230616
    """
    transform, width, height = _grid_geometry(bbox, res_x, res_y)

    # Reverse spectral bands to B12,...,B2 (vchips_v2 convention)
    spectral = composite_b2_to_b12[::-1]   # (10, n_subset)

    # Date band: valid date where spectral is valid, NODATA elsewhere
    valid_px  = composite_b2_to_b12[0] != int(NODATA)
    date_row  = np.where(valid_px, date_yyyymmdd, int(NODATA)).astype(np.int32)

    all_bands = np.vstack([spectral, date_row[np.newaxis, :]])  # (11, n_subset)

    # Scatter flat pixels into (11, H, W) grid
    grid = np.full((11, height, width), int(NODATA), dtype=np.int32)
    rows, cols = tf_rowcol(transform, subset_xs, subset_ys)
    rows = np.asarray(rows, dtype=np.intp)
    cols = np.asarray(cols, dtype=np.intp)
    in_b = (rows >= 0) & (rows < height) & (cols >= 0) & (cols < width)
    grid[:, rows[in_b], cols[in_b]] = all_bands[:, in_b]

    out_path.parent.mkdir(parents=True, exist_ok=True)
    meta = {
        'driver': 'GTiff', 'dtype': 'int32', 'nodata': int(NODATA),
        'width': width, 'height': height, 'count': 11,
        'crs': CRS.from_epsg(CRS_EPSG), 'transform': transform,
        'compress': 'lzw',
    }
    with rasterio.open(out_path, 'w', **meta) as dst:
        dst.write(grid)
        for i, name in enumerate(BAND_NAMES, 1):
            dst.set_band_description(i, name)
        dst.set_band_description(11, 'Date')
    print(f"      -> {out_path.name}")


def write_mask_vchip(before_comp, after_comp, subset_xs, subset_ys,
                     bbox, res_x, res_y, out_path):
    """Write a 1-band uint8 mask vchip GeoTIFF.

    Value 0   : background (no change at this location).
    Value 255 : NoData — before or after has NODATA in first band,
                or pixel has no HDF5 spatial coverage within the bbox.
    """
    transform, width, height = _grid_geometry(bbox, res_x, res_y)

    # Pixels where either composite is NoData → mask value 255
    nodata_px = (before_comp[0] == int(NODATA)) | (after_comp[0] == int(NODATA))
    mask_flat = np.where(nodata_px, int(NODATA_U8), 0).astype(np.uint8)

    # Grid initialised to 255; covered pixels receive their mask value
    grid = np.full((height, width), int(NODATA_U8), dtype=np.uint8)
    rows, cols = tf_rowcol(transform, subset_xs, subset_ys)
    rows = np.asarray(rows, dtype=np.intp)
    cols = np.asarray(cols, dtype=np.intp)
    in_b = (rows >= 0) & (rows < height) & (cols >= 0) & (cols < width)
    grid[rows[in_b], cols[in_b]] = mask_flat[in_b]

    out_path.parent.mkdir(parents=True, exist_ok=True)
    meta = {
        'driver': 'GTiff', 'dtype': 'uint8', 'nodata': int(NODATA_U8),
        'width': width, 'height': height, 'count': 1,
        'crs': CRS.from_epsg(CRS_EPSG), 'transform': transform,
        'compress': 'lzw',
    }
    with rasterio.open(out_path, 'w', **meta) as dst:
        dst.write(grid[np.newaxis, :, :])
    print(f"      -> {out_path.name}")


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    if not BBOXES:
        print("No bounding boxes defined in BBOXES — nothing to do.")
        return
    if not DATES:
        print("No dates defined in DATES — nothing to do.")
        return

    # Validate bbox dimensions: neither side may exceed 6000 m
    MAX_SIDE_M = 6000.0
    bad = []
    for bbox in BBOXES:
        x_min, y_min, x_max, y_max = bbox
        dx = x_max - x_min
        dy = y_max - y_min
        if dx > MAX_SIDE_M or dy > MAX_SIDE_M:
            bad.append((bbox, dx, dy))
    if bad:
        print("[Error] The following bounding boxes exceed the 6000 m side limit:")
        for bbox, dx, dy in bad:
            print(f"  bbox={bbox}  width={dx:.1f} m  height={dy:.1f} m")
        print("Aborting — fix BBOXES and re-run.")
        return

    print(f"Opening HDF5: {HDF5_PATH}")
    with h5py.File(HDF5_PATH, 'r') as f:
        xs_all = f['xs_new'][:].astype(np.float64)
        ys_all = f['ys_new'][:].astype(np.float64)
        ts_all = f['ts'][:].astype(int)

    res_x, res_y = _estimate_resolution(xs_all, ys_all)
    print(f"Estimated pixel resolution: {res_x} m × {res_y} m")
    print(f"HDF5: {len(ts_all)} timestamps, {len(xs_all):,} pixels\n")

    total  = len(DATES) * len(BBOXES)
    n_done = 0

    with h5py.File(HDF5_PATH, 'r') as f:
        for date_str in DATES:
            d             = date.fromisoformat(date_str)
            date_ordinal  = d.toordinal()
            date_yyyymmdd = int(d.strftime("%Y%m%d"))

            for bbox in BBOXES:
                n_done += 1
                x_min, y_min, x_max, y_max = bbox
                cx   = int(round((x_min + x_max) / 2))
                cy   = int(round((y_min + y_max) / 2))
                stem = f"vchip_out_{cx}_{cy}_{date_yyyymmdd}"

                print(f"[{n_done}/{total}] {stem}  bbox={bbox}")

                subset_idx = _spatial_subset(xs_all, ys_all, bbox)
                if len(subset_idx) == 0:
                    print("  [Skip] No HDF5 pixels found within bbox.\n")
                    continue

                subset_xs = xs_all[subset_idx]
                subset_ys = ys_all[subset_idx]
                print(f"  {len(subset_idx):,} HDF5 pixels in subset")

                print("  Building before composite...")
                before_comp = build_composite(
                    f, ts_all, subset_idx, date_ordinal, 'before')

                print("  Building after composite...")
                after_comp = build_composite(
                    f, ts_all, subset_idx, date_ordinal, 'after')

                print("  Writing vchips...")
                write_source_vchip(
                    before_comp, subset_xs, subset_ys,
                    bbox, res_x, res_y, date_yyyymmdd,
                    SOURCE_DIR / f"{stem}_before.tif",
                )
                write_source_vchip(
                    after_comp, subset_xs, subset_ys,
                    bbox, res_x, res_y, date_yyyymmdd,
                    SOURCE_DIR / f"{stem}_after.tif",
                )
                write_mask_vchip(
                    before_comp, after_comp, subset_xs, subset_ys,
                    bbox, res_x, res_y,
                    MASK_DIR / f"{stem}_mask.tif",
                )
                print()

    print(f"Done — {n_done} triplet(s) written to {OUTPUT_ROOT}")


if __name__ == "__main__":
    main()
