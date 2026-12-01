"""
qgis_load_hdf5_timestamps.py  —  QGIS Python console script.

Loads the GeoTIFFs produced by hdf5_to_tifs_for_qgis.py into QGIS,
one layer per timestamp, ordered newest-at-top in a dedicated group.

Dependencies: NONE beyond the QGIS Python environment (stdlib json/pathlib only).
Run hdf5_to_tifs_for_qgis.py first (in the project venv) to create the TIFs.

False-colour composite
-----------------------
  Red   = GeoTIFF band 1  (HDF5 B4,  S2 665 nm, red)
  Green = GeoTIFF band 2  (HDF5 B8a, S2 865 nm, NIR)
  Blue  = GeoTIFF band 3  (HDF5 B11, S2 1610 nm, SWIR)

Contrast stretch: q2–q98 stored in layers_meta.json by the pre-processing script.
"""

import json
from pathlib import Path

from qgis.core import (
    QgsContrastEnhancement,
    QgsMultiBandColorRenderer,
    QgsProject,
    QgsRasterLayer,
)
from qgis.utils import iface

# ── Configuration ──────────────────────────────────────────────────────────────
OUT_DIR    = Path(r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\reconstructed_tifs")
GROUP_NAME = OUT_DIR.name   # name shown in the QGIS Layers panel

# ── Read metadata produced by hdf5_to_tifs_for_qgis.py ────────────────────────
json_path = OUT_DIR / 'layers_meta.json'
if not json_path.exists():
    raise FileNotFoundError(
        f"{json_path} not found.\n"
        "Run hdf5_to_tifs_for_qgis.py first to create the GeoTIFFs."
    )

with open(json_path) as fj:
    meta = json.load(fj)   # list of dicts, ordered oldest → newest

print(f"Loaded metadata for {len(meta)} timestamps from {json_path}")

# ── Create layer group at the top of the Layers panel ─────────────────────────
root  = QgsProject.instance().layerTreeRoot()
group = root.insertGroup(0, GROUP_NAME)

# ── Load layers — reversed so newest ends up at top of the group ───────────────
for entry in reversed(meta):
    tif   = OUT_DIR / entry['tif']
    label = entry['label']
    q_lo  = entry['q_lo']   # [r, g, b]
    q_hi  = entry['q_hi']   # [r, g, b]

    if not tif.exists():
        print(f"  WARNING: {tif} not found, skipping.")
        continue

    layer = QgsRasterLayer(str(tif), label)
    if not layer.isValid():
        print(f"  WARNING: QGIS could not load {tif}, skipping.")
        continue

    QgsProject.instance().addMapLayer(layer, False)

    # False-colour renderer: bands 1, 2, 3 → R, G, B
    dp       = layer.dataProvider()
    renderer = QgsMultiBandColorRenderer(dp, 1, 2, 3)

    for setter, lo, hi, band in [
        (renderer.setRedContrastEnhancement,   q_lo[0], q_hi[0], 1),
        (renderer.setGreenContrastEnhancement, q_lo[1], q_hi[1], 2),
        (renderer.setBlueContrastEnhancement,  q_lo[2], q_hi[2], 3),
    ]:
        ce = QgsContrastEnhancement(dp.dataType(band))
        ce.setContrastEnhancementAlgorithm(QgsContrastEnhancement.StretchToMinimumMaximum)
        ce.setMinimumValue(float(lo))
        ce.setMaximumValue(float(hi))
        setter(ce)

    layer.setRenderer(renderer)
    layer.triggerRepaint()
    group.addLayer(layer)

iface.mapCanvas().refresh()
print(f"Loaded {len(meta)} layers into group '{GROUP_NAME}'. Done.")
