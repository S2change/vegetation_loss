"""
hdf5_to_tifs_for_qgis.py  —  standalone pre-processing script.

Reads a chip-chunked HDF5 file and writes one 3-band GeoTIFF per timestamp
plus a layers_meta.json file.  Run this OUTSIDE QGIS (in the project venv),
then open qgis_load_hdf5_timestamps.py in the QGIS console.

Output (in OUT_DIR)
-------------------
  ts_00_2025-10-28.tif   3-band uint16 GeoTIFF (B4, B8a, B11), LZW-compressed
  ts_01_2025-10-30.tif
  ...
  layers_meta.json       labels + q2/q98 per band for the QGIS script

Usage
-----
    python hdf5_to_tifs_for_qgis.py
"""

import json
from datetime import date
from pathlib import Path

import h5py
import numpy as np
import rasterio
from rasterio.crs import CRS
from rasterio.transform import from_bounds

# ── Configuration ──────────────────────────────────────────────────────────────
# SOURCE = 'chunked' : read from the chip-chunked extraction file (default)
# SOURCE = 'original': read directly from the master HDF5 — use this to verify
#                      that no valid pixels were lost during chip-chunking.
#                      Produces TIFs into a separate subfolder so the two sets
#                      can be compared side-by-side with analyze_nodata_proportion.py
SOURCE = 'chunked' #'original' #

HDF5_CHUNKED  = Path(r"H:\outputs_ROI\hdf5\T29SMD\hdf5\T29SMD.h5")
HDF5_ORIGINAL = "" #Path(r"H:\outputs_ROI\hdf5\T29TPG\T29TPG.h5")

OUT_DIR_CHUNKED  = Path(r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\reconstructed_tifs")
OUT_DIR_ORIGINAL = "" #Path(r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\reconstructed_tifs_original")

# ── Temporal and spatial filter ────────────────────────────────────────────────
# Set to None to use the full date range / full spatial extent.
MIN_DATE = '2026-04-15' #' None   # 'yyyy-mm-dd'
MAX_DATE = '2026-05-31' # None   # 'yyyy-mm-dd'
# 501499.968,4378235.635
D=500
BBOX     = (501499.968-D, 4378235.635-D,501499.968+D,4378235.635+D) # None   # (X_MIN, Y_MIN, X_MAX, Y_MAX) in the same CRS as xs/ys in the HDF5

NODATA_VAL = 65535
PIXEL_RES  = 10     # Sentinel-2 native resolution, metres

# 0-based HDF5 band indices for the false-colour composite
# BAND_NAMES order: B2 B3 B4 B5 B6 B7 B8 B8a B11 B12
#                    0  1  2  3  4  5  6   7   8   9
R_IDX, G_IDX, B_IDX = 7, 2, 1 #2, 7, 8   # B4, B8a, B11

# ── Resolve source ─────────────────────────────────────────────────────────────
if SOURCE == 'original':
    HDF5_PATH = HDF5_ORIGINAL
    OUT_DIR   = OUT_DIR_ORIGINAL
else:
    HDF5_PATH = HDF5_CHUNKED
    OUT_DIR   = OUT_DIR_CHUNKED

OUT_DIR.mkdir(parents=True, exist_ok=True)
# delete stale files from output directory
for _f in OUT_DIR.glob("*.tif"):
    _f.unlink()

# ── Load HDF5 metadata ─────────────────────────────────────────────────────────
print(f"Source  : {SOURCE}")
print(f"Opening {HDF5_PATH} …")
with h5py.File(HDF5_PATH, 'r') as f:
    xs_all  = f['xs_new'][:]          # (P,) — all real pixels, no padding
    ys_all  = f['ys_new'][:]
    ts_ord_all = f['ts'][:]
    cloud_cover_pt = f['cloud_cover_pt'][:]
    clear_pixel_count_pt = f['clear_pixel_count_pt'][:]
    S2_filename=f['S2_filename'][:]
    n_ts_src   = f['values'].shape[0]

    # Select timestamps within [MIN_DATE, MAX_DATE] (None = no bound)
    min_ord = date.fromisoformat(MIN_DATE).toordinal() if MIN_DATE is not None else int(ts_ord_all.min())
    max_ord = date.fromisoformat(MAX_DATE).toordinal() if MAX_DATE is not None else int(ts_ord_all.max())
    ts_src_idx = np.where((ts_ord_all >= min_ord) & (ts_ord_all <= max_ord))[0]
    n_ts  = len(ts_src_idx)
    ts_ord  = ts_ord_all[ts_src_idx]
    S2_filename  = S2_filename[ts_src_idx]
    cloud_cover_pt  = cloud_cover_pt[ts_src_idx]
    clear_pixel_count_pt  = clear_pixel_count_pt[ts_src_idx]
    real_mask = xs_all != -9999          # exclude padding slots (COORD_NODATA)
    if BBOX is not None:
        x_min_bb, y_min_bb, x_max_bb, y_max_bb = BBOX
        real_mask &= (xs_all >= x_min_bb) & (xs_all <= x_max_bb) \
                   & (ys_all >= y_min_bb) & (ys_all <= y_max_bb)
    real_idx  = np.where(real_mask)[0]
    xs_real   = xs_all[real_mask]
    ys_real   = ys_all[real_mask]
    
    # crs
    crs_wkt = f.attrs.get('crs', None)

print(f"  {n_ts} timestamps to write | {len(real_idx):,} real pixels")
print(f"  Output → {OUT_DIR}")

x_min, x_max = int(xs_real.min()), int(xs_real.max())
y_min, y_max = int(ys_real.min()), int(ys_real.max())

ncols = (x_max - x_min) // PIXEL_RES + 1
nrows = (y_max - y_min) // PIXEL_RES + 1
print(f"  Grid: {ncols} × {nrows} px  "
      f"({ncols * PIXEL_RES / 1000:.0f} × {nrows * PIXEL_RES / 1000:.0f} km)")

col_all = ((xs_real - x_min) // PIXEL_RES).astype(np.int32)
row_all = ((y_max - ys_real) // PIXEL_RES).astype(np.int32)

transform = from_bounds(
    west   = x_min - PIXEL_RES / 2,
    south  = y_min - PIXEL_RES / 2,
    east   = x_max + PIXEL_RES / 2,
    north  = y_max + PIXEL_RES / 2,
    width  = ncols,
    height = nrows,
)
crs_rio = CRS.from_wkt(crs_wkt) if crs_wkt else CRS.from_epsg(32629)

# ── Write one GeoTIFF per timestamp ───────────────────────────────────────────
meta = []   # collected for layers_meta.json

with h5py.File(HDF5_PATH, 'r') as f:
    for t_local, t_src in enumerate(ts_src_idx):
        dt    = date.fromordinal(int(ts_ord[t_local]))
        label = f"{dt}  (ts {t_local:02d})"
        tif   = OUT_DIR / f"{S2_filename[t_local].decode('ascii')}_{dt}_{clear_pixel_count_pt[t_local]}_{cloud_cover_pt[t_local]}.tif"
        print(f"  [{t_local+1:>2}/{n_ts}] {label}", end='\r')

        if not tif.exists():
            data_all = f['values'][int(t_src), :, :]   # works for both layouts
            data_rgb = data_all[[R_IDX, G_IDX, B_IDX], :]   # (3, N_pix)

            q_lo = np.zeros(3, dtype=np.float64)
            q_hi = np.full(3, float(NODATA_VAL), dtype=np.float64)
            for b in range(3):
                vals = data_rgb[b, real_idx]
                vals = vals[vals != NODATA_VAL]
                if vals.size > 0:
                    q_lo[b] = float(np.percentile(vals, 2))
                    q_hi[b] = float(np.percentile(vals, 98))

            bands_2d = np.full((3, nrows, ncols), NODATA_VAL, dtype=np.uint16)
            for b in range(3):
                bands_2d[b, row_all, col_all] = data_rgb[b, real_idx]

            with rasterio.open(
                tif, 'w',
                driver='GTiff', dtype='uint16',
                count=3, width=ncols, height=nrows,
                crs=crs_rio, transform=transform,
                nodata=NODATA_VAL, compress='lzw',
            ) as dst:
                dst.write(bands_2d)
        else:
            # Recover quantiles stored in the existing file's band tags
            with rasterio.open(tif) as src:
                q_lo = np.array([float(src.tags(b).get('q_lo', 0))
                                 for b in (1, 2, 3)])
                q_hi = np.array([float(src.tags(b).get('q_hi', NODATA_VAL))
                                 for b in (1, 2, 3)])

        meta.append({
            'tif':   tif.name,
            'label': label,
            'q_lo':  q_lo.tolist(),
            'q_hi':  q_hi.tolist(),
        })

# ── Write JSON metadata for the QGIS script ───────────────────────────────────
json_path = OUT_DIR / 'layers_meta.json'
with open(json_path, 'w') as fj:
    json.dump(meta, fj, indent=2)

print(f"\nDone.")
print(f"  {n_ts} GeoTIFFs  → {OUT_DIR}")
print(f"  metadata       → {json_path}")
print(f"\nNow run qgis_load_hdf5_timestamps.py in the QGIS console.")
