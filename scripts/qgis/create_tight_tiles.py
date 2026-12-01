"""
create_tight_tiles.py

Creates sentinel2_pt_tiles_tight_boxes.gpkg with 2 * 17 = 34 features:
  - mode = "tile"       : full Sentinel-2 tile bounding box
  - mode = "tight bbox" : tight bounding box of the land mask (value == 0)

CRS: EPSG:32629

Run from any Python environment that has geopandas:
    python create_tight_tiles.py
"""

import geopandas as gpd
from shapely.geometry import box

# (tile_name, (left, bottom, right, top) tile bounds, (left, bottom, right, top) tight bbox)
TILES = [
    ("T29SMC", (399960, 4190220, 509760, 4300020), (454470, 4197220, 509760, 4300020)),
    ("T29SMD", (399960, 4290240, 509760, 4400040), (453450, 4290240, 509760, 4400040)),
    ("T29SNB", (499980, 4090200, 609780, 4200000), (499980, 4090200, 609780, 4200000)),
    ("T29SNC", (499980, 4190220, 609780, 4300020), (499980, 4190220, 609780, 4300020)),
    ("T29SND", (499980, 4290240, 609780, 4400040), (499980, 4290240, 609780, 4400040)),
    ("T29SPB", (600000, 4090200, 709800, 4200000), (600000, 4090200, 655530, 4200000)),
    ("T29SPC", (600000, 4190220, 709800, 4300020), (600000, 4190220, 683130, 4300020)),
    ("T29SPD", (600000, 4290240, 709800, 4400040), (600000, 4290240, 679410, 4400040)),
    ("T29TME", (399960, 4390200, 509760, 4500000), (492090, 4390200, 509760, 4460380)),
    ("T29TNE", (499980, 4390200, 609780, 4500000), (499980, 4390200, 609780, 4500000)),
    ("T29TNF", (499980, 4490220, 609780, 4600020), (515130, 4490220, 609780, 4600020)),
    ("T29TNG", (499980, 4590240, 609780, 4700040), (507810, 4590240, 609780, 4669240)),
    ("T29TPE", (600000, 4390200, 709800, 4500000), (600000, 4390200, 690450, 4500000)),
    ("T29TPF", (600000, 4490220, 709800, 4600020), (600000, 4490220, 709800, 4600020)),
    ("T29TPG", (600000, 4590240, 709800, 4700040), (600000, 4590240, 709800, 4653280)),
    ("T29TQF", (699960, 4490220, 809760, 4600020), (699960, 4566040, 732690, 4600020)),
    ("T29TQG", (699960, 4590240, 809760, 4700040), (699960, 4590240, 736410, 4651000)),
]

OUT_PATH = (
    r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5"
    r"\S2_orbits_tiles\sentinel2_pt_tiles_tight_boxes.gpkg"
)

rows = []
for tile, (l, b, r, t), (tl, tb, tr, tt) in TILES:
    rows.append({"tile": tile, "mode": "tile",       "geometry": box(l,  b,  r,  t)})
    rows.append({"tile": tile, "mode": "tight bbox",  "geometry": box(tl, tb, tr, tt)})

gdf = gpd.GeoDataFrame(rows, crs="EPSG:32629")
gdf.to_file(OUT_PATH, driver="GPKG", layer="tiles")
print(f"Written {len(gdf)} features → {OUT_PATH}")
