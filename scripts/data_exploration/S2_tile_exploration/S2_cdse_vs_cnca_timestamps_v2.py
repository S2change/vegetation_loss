"""
S2_cdse_vs_cnca_timestamps_v2.py

Match Sentinel-2 filenames stored in an HDF5 file (dataset 'S2_original_filenames')
against the CDSE OData catalog CSVs produced by sentinel_hub_s2_exploration.py.

Matching key: satellite + sensing_datetime + relative_orbit + tile
  - OData name  : S2C_MSIL2A_20260101T113511_N0511_R080_T29SMD_20260101T131911.SAFE
  - HDF5 entry  : S2A_MSIL2A_20230104-112451_N0509_R037_T29SMD_20230104T150901
    (possible dash instead of T in sensing datetime; multiple names joined by '__')

Output columns (chronological by sensing datetime):
  filename, cloud_cover, clear_pixel_count_pt, count_orbit_pixels_pt, cloud_cover_pt

'---' is written when a filename has no counterpart in the other source.
"""

import csv
from pathlib import Path

import h5py
import numpy as np

# ── Configuration ──────────────────────────────────────────────────────────────
HDF5_PATH = Path(r"H:\outputs_ROI\hdf5\T29SNB\hdf5\T29SNB.h5")
ODATA_DIR = Path(r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\S2_tiles_timestamps")
OUT_PATH  = Path(r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\testes_cnca_filtar_hdf5_nuvems\T29SND_CNCA_vs_ODATA_2023_2024.txt")
TILE      = "T29SNB"
MISSING   = "---"


# ── Filename helpers ───────────────────────────────────────────────────────────

def normalize(name: str) -> str:
    """Return a canonical filename: no .SAFE suffix, dash→T in sensing datetime."""
    name = name.removesuffix(".SAFE").strip()
    parts = name.split("_")
    if len(parts) >= 3:
        parts[2] = parts[2].replace("-", "T", 1)   # 20230104-112451 → 20230104T112451
    return "_".join(parts)


def match_key(norm: str) -> str:
    """Satellite + sensing_datetime + relative_orbit + tile — robust across baseline/processing variants."""
    parts = norm.split("_")
    if len(parts) >= 6:
        return f"{parts[0]}_{parts[2]}_{parts[4]}_{parts[5]}"
    return norm


def sensing_sort_key(norm: str) -> str:
    """yyyymmddThhmmss string for chronological sort."""
    parts = norm.split("_")
    return parts[2] if len(parts) >= 3 else ""


# ── Load OData CSVs ────────────────────────────────────────────────────────────

odata: dict[str, dict] = {}   # match_key → {filename, cloud_cover}

csv_files = sorted(ODATA_DIR.glob(f"cdse_*_{TILE}.csv"))
if not csv_files:
    csv_files = sorted(ODATA_DIR.glob("cdse_*.csv"))

for csv_path in csv_files:
    with open(csv_path, newline="") as fh:
        for row in csv.DictReader(fh):
            raw = row.get("name", "").strip()
            if not raw:
                continue
            norm = normalize(raw)
            key  = match_key(norm)
            odata[key] = {"filename": norm, "cloud_cover": row.get("cloud_cover", MISSING)}

print(f"OData : {len(odata)} unique scenes from {len(csv_files)} CSV file(s)")


# ── Load HDF5 ──────────────────────────────────────────────────────────────────

hdf5: dict[str, dict] = {}    # match_key → {filename, clear_pixel_count_pt, ...}

with h5py.File(HDF5_PATH, "r") as f:
    raw_names = f["S2_original_filenames"][:]
    clear_px  = f["clear_pixel_count_pt"][:]
    orbit_px  = f["count_orbit_pixels_pt"][:]
    cloud_pt  = f["cloud_cover_pt"][:]

    for i, raw in enumerate(raw_names):
        entry = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
        for part in entry.split("__"):
            part = part.strip()
            if not part:
                continue
            norm = normalize(part)
            key  = match_key(norm)
            hdf5[key] = {
                "filename":              norm,
                "clear_pixel_count_pt":  clear_px[i],
                "count_orbit_pixels_pt": orbit_px[i],
                "cloud_cover_pt":        cloud_pt[i],
            }

print(f"HDF5  : {len(hdf5)} unique scenes")


# ── Merge and sort ─────────────────────────────────────────────────────────────

rows = []
for key in set(odata) | set(hdf5):
    od = odata.get(key)
    hd = hdf5.get(key)
    name = (od or hd)["filename"]   # prefer OData canonical form
    rows.append({
        "filename":              name,
        "cloud_cover":           od["cloud_cover"]           if od else MISSING,
        "clear_pixel_count_pt":  hd["clear_pixel_count_pt"]  if hd else MISSING,
        "count_orbit_pixels_pt": hd["count_orbit_pixels_pt"] if hd else MISSING,
        "cloud_cover_pt":        hd["cloud_cover_pt"]        if hd else MISSING,
    })

rows.sort(key=lambda r: sensing_sort_key(r["filename"]))


# ── Write CSV ──────────────────────────────────────────────────────────────────

OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
fieldnames = ["filename", "cloud_cover", "clear_pixel_count_pt",
              "count_orbit_pixels_pt", "cloud_cover_pt"]

with open(OUT_PATH, "w", newline="") as fh:
    writer = csv.DictWriter(fh, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(rows)

n_both  = sum(1 for r in rows if r["cloud_cover"] != MISSING and r["clear_pixel_count_pt"] != MISSING)
n_oonly = sum(1 for r in rows if r["clear_pixel_count_pt"] == MISSING)
n_honly = sum(1 for r in rows if r["cloud_cover"] == MISSING)
print(f"\nOutput: {OUT_PATH}")
print(f"  {len(rows)} rows total: {n_both} matched both, {n_oonly} OData-only, {n_honly} HDF5-only")
