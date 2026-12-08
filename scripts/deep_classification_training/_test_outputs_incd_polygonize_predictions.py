"""
test_outputs_incd_polygonize_predictions.py

Polygonizes all non-background patches from the predicted GeoTIFFs in
C.TEST_DET_PATH and writes them to a single GeoPackage.

Pixel values:
    0   → background (skipped)
    1   → Cuts
    2   → Fires
    255 → NoData

Detection date is parsed from the filename, expected to contain a
YYYY-MM-DD substring (e.g. "T29TPE_block_001_001_2023-06-16_20.tif").

Output attributes per polygon:
    label   : "Cuts" | "Fires" | "NoData"
    value   : raw pixel value (int)
    date    : detection date (str, YYYY-MM-DD)
    source  : stem of the source prediction file

Usage:
    python test_outputs_incd_polygonize_predictions.py
"""

import re
from pathlib import Path

import numpy as np
import rasterio
from rasterio.features import shapes
from shapely.geometry import shape
import geopandas as gpd

import configs as C

# ── Constants ─────────────────────────────────────────────────────────────────
DET_DIR  = Path(C.TEST_DET_PATH)
OUT_GPKG = DET_DIR.parent / "predictions.gpkg"
LAYER    = "predictions"

LABEL_MAP = {1: "Cuts", 2: "Fires", 255: "NoData"}
_DATE_RE  = re.compile(r'\d{4}-\d{2}-\d{2}')


# ── Helpers ───────────────────────────────────────────────────────────────────

def _extract_date(stem):
    """Return the first YYYY-MM-DD substring found in stem, or None."""
    m = _DATE_RE.search(stem)
    return m.group() if m else None


def _polygonize(tif_path):
    """Return (list-of-records, CRS) for all non-background patches in tif_path."""
    stem     = Path(tif_path).stem
    date_str = _extract_date(stem)
    if date_str is None:
        print(f"  [Warning] {stem}: no YYYY-MM-DD date found in filename.")

    records = []
    with rasterio.open(tif_path) as src:
        data      = src.read(1).astype(np.uint8)
        transform = src.transform
        crs       = src.crs

    # polygonize all non-background pixels
    non_background = (data != 0).astype(np.uint8)
    if not non_background.any():
        return records, crs

    for geom_dict, value in shapes(data, mask=non_background, transform=transform):
        val = int(value)
        records.append({
            "geometry": shape(geom_dict),
            "label":    LABEL_MAP.get(val, f"Unknown({val})"),
            "value":    val,
            "date":     date_str,
            "source":   stem,
        })

    return records, crs


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    tif_files = sorted(DET_DIR.glob("*.tif"))
    print(f"Found {len(tif_files)} prediction file(s) in {DET_DIR}\n")

    all_records = []
    crs = None

    for tif_path in tif_files:
        records, file_crs = _polygonize(tif_path)
        print(f"  {tif_path.name}: {len(records)} polygon(s)")
        all_records.extend(records)
        if crs is None:
            crs = file_crs
        elif file_crs and file_crs != crs:
            print(f"  [Warning] CRS mismatch in {tif_path.name} — reprojection may be needed.")

    if not all_records:
        print("\nNo non-background polygons found — GeoPackage not written.")
        return

    gdf = gpd.GeoDataFrame(all_records, crs=crs)
    gdf.to_file(OUT_GPKG, driver="GPKG", layer=LAYER)
    print(f"\nDone. {len(gdf)} polygon(s) → {OUT_GPKG}  (layer: '{LAYER}')")


if __name__ == "__main__":
    main()
