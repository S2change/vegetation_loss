"""
read_vchip_masks_create_geopackage.py

Reads all vchip mask GeoTIFFs in MASK_DIR, polygonises them, attaches
attributes (date, label, value, description, tile) and writes the combined
result to a single GeoPackage.

Filename convention handled:
    vchip_{x}_{y}_{yyyymmdd}_mask.tif
    vchip_out_{x}_{y}_{yyyymmdd}_mask.tif
where x, y are the chip-centre coordinates in EPSG:32629.
"""

import re
from pathlib import Path

import geopandas as gpd
import rasterio
from rasterio.features import shapes
from shapely.geometry import Point, shape

# ── Paths ─────────────────────────────────────────────────────────────────────
MASK_DIR   = Path(r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\vchips_v2_10bands_jun_2026\mask_rasters")
TILES_GPKG = Path(r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\S2_orbits_tiles\sentinel2_tiles_PT_32629.gpkg")
OUT_DIR    = Path(r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\vchips_v2_10bands_jun_2026\all_vchips_masks")
OUT_GPKG   = OUT_DIR / "all_vchips_masks.gpkg"
CRS        = "EPSG:32629"

# ── Label table ───────────────────────────────────────────────────────────────
LABEL_TABLE = {
    0:   ("nao_alteracao", "No change / stable area"),
    1:   ("corte",         "Cut / logging / removal"),
    2:   ("outro",         "Other type of change"),
    3:   ("agricultura",   "Agricultural change"),
    4:   ("fogo",          "Fire-related change"),
    255: ("nodata",        "NoData / outside interpreted mask"),
}

# ── Filename pattern ──────────────────────────────────────────────────────────
_FNAME_RE = re.compile(r"vchip(?:_out)?_(\d+)_(\d+)_(\d{8})_mask\.tif$")


def parse_filename(path: Path):
    """Return (x, y, date_str 'yyyy-mm-dd') from a mask filename, or None."""
    m = _FNAME_RE.match(path.name)
    if not m:
        return None
    x, y = int(m.group(1)), int(m.group(2))
    raw = m.group(3)
    return x, y, f"{raw[:4]}-{raw[4:6]}-{raw[6:]}"


def find_tile(x: int, y: int, tiles_gdf: gpd.GeoDataFrame) -> str:
    """Return the S2 tile Name that best contains point (x, y).

    When the point falls inside multiple tiles (S2 tiles overlap), pick the
    tile whose boundary is farthest from the point, i.e. the one where the
    chip centre is most deeply inside the tile footprint.
    Falls back to the nearest tile if the point lies outside all geometries.
    """
    pt = Point(x, y)
    containing = tiles_gdf[tiles_gdf.geometry.contains(pt)]
    if containing.empty:
        idx = tiles_gdf.geometry.distance(pt).idxmin()
        return tiles_gdf.loc[idx, "Name"]
    if len(containing) == 1:
        return containing.iloc[0]["Name"]
    dists = containing.geometry.boundary.distance(pt)
    return containing.loc[dists.idxmax(), "Name"]


def polygonise_mask(tif_path: Path, date_str: str, tile_name: str) -> list:
    """Polygonise one mask GeoTIFF; return a list of feature dicts."""
    records = []
    with rasterio.open(tif_path) as src:
        data = src.read(1)
        transform = src.transform
        # mask=None → all pixels are valid; shapes() groups connected same-value pixels
        for geom_dict, pixel_val in shapes(data, mask=None, transform=transform):
            pixel_val = int(pixel_val)
            if pixel_val not in LABEL_TABLE:
                continue
            label, description = LABEL_TABLE[pixel_val]
            records.append({
                "geometry":    shape(geom_dict),
                "date":        date_str,
                "label":       label,
                "value":       pixel_val,
                "description": description,
                "tile":        tile_name,
            })
    return records


def main():
    OUT_DIR.mkdir(parents=True, exist_ok=True)

    print(f"Loading S2 tiles from:\n  {TILES_GPKG}")
    tiles_gdf = gpd.read_file(TILES_GPKG)

    mask_files = sorted(MASK_DIR.glob("vchip*_mask.tif"))
    print(f"Found {len(mask_files)} mask files in:\n  {MASK_DIR}\n")

    all_records = []
    for tif_path in mask_files:
        parsed = parse_filename(tif_path)
        if parsed is None:
            print(f"  SKIP (unrecognised name): {tif_path.name}")
            continue
        x, y, date_str = parsed
        tile_name = find_tile(x, y, tiles_gdf)
        records = polygonise_mask(tif_path, date_str, tile_name)
        all_records.extend(records)
        print(f"  {tif_path.name}  →  {len(records):4d} polygons  tile={tile_name}")

    if not all_records:
        print("\nNo polygons produced — nothing to write.")
        return

    gdf = gpd.GeoDataFrame(all_records, crs=CRS)
    gdf["value"] = gdf["value"].astype("int16")

    print(f"\nWriting {len(gdf)} total features to:\n  {OUT_GPKG}")
    gdf.to_file(OUT_GPKG, driver="GPKG", layer="vchip_masks")
    print("Done.")


if __name__ == "__main__":
    main()
