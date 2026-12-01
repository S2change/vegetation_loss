"""
qgis_display_labels_dates_testing_predictions.py

Display change-detection results in QGIS with date-aware symbology.

Layers (top → bottom in the panel):
  1. Ardida 2023   — polygons coloured by month
  2. INCD preds    — polygons, colour by class_id, opacity ramps with date  (optional)
  3. Local preds   — polygons, colour by label,    opacity ramps with date  (optional)
  4. DGT_mask      — light-gray overlay
  5. Google Satellite — XYZ background

Run from the QGIS Python console:
    exec(open(r"<full path to this file>").read())
"""

import re
from collections import defaultdict

from qgis.core import (
    QgsFillSymbol,
    QgsProject,
    QgsRasterLayer,
    QgsRuleBasedRenderer,
    QgsSingleSymbolRenderer,
    QgsVectorLayer,
)
from qgis.utils import iface
from PyQt5.QtGui import QColor

# ── Paths ─────────────────────────────────────────────────────────────────────
PRED_GPKG_LOCAL = None #r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\testing_data\predictions.gpkg"
PRED_GPKG_INCD  = r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\outputs_incd\full_country\DL_MBPV_v3_20230201_20250131.gpkg" # None   # e.g. r"C:\...\T29TNE\incd_predictions.gpkg" or None to skip

DGT_GPKG    = r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\DGT_mask_dissolve\DGT_Mask_dissolve.gpkg"
ARDIDA_SHP  = r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\harmonized\ICNF\Data\ardida_2023.shp"

PRED_LAYER_NAME = "predictions"   # layer name inside PRED_GPKG_LOCAL
DGT_LAYER_NAME  = "DGT_mask"

# ── Label colours: (hue 0-359, saturation 0-255, lightness 0-255) ─────────────
# Older dates get lower opacity; newer dates get ALPHA_NEWEST.
LABEL_HSL = {
    "Fires":  (  0, 230, 110),   # vivid red
    "Cuts":   ( 48, 240, 130),   # vivid golden-yellow
    "NoData": (215, 200, 145),   # vivid blue
}
ALPHA_OLDEST = 55    # ~22 % opacity  (0 – 255)
ALPHA_NEWEST = 230   # ~90 % opacity

# INCD class_id → label name (must match LABEL_HSL keys)
INCD_CLASS_LABELS = {1: "Cuts", 2: "Fires"}


# ── Helpers ───────────────────────────────────────────────────────────────────

def _hsl_color(hue, sat, light, alpha=255):
    c = QColor()
    c.setHsl(hue, sat, light)
    c.setAlpha(alpha)
    return c


def _fill_symbol(color, outline=False):
    return QgsFillSymbol.createSimple({
        "color":         color.name(QColor.HexArgb),
        "outline_style": "solid" if outline else "no",
        "outline_color": "#777777",
        "outline_width": "0.15",
    })


def _build_date_rules(root, class_date_pairs, date_rank, filter_expr_fn):
    """Append one rule per (label, date) to root with opacity scaled by date rank.

    class_date_pairs : list of (label_name, sorted_date_list)
    date_rank        : dict {date_str: 0.0..1.0}
    filter_expr_fn   : callable(label, date_str) -> QGIS filter expression
    """
    for label, dates in class_date_pairs:
        h, s, l = LABEL_HSL.get(label, (0, 0, 150))
        for date_str in dates:
            rank  = date_rank.get(date_str, 0.5)
            alpha = int(ALPHA_OLDEST + rank * (ALPHA_NEWEST - ALPHA_OLDEST))
            rule  = QgsRuleBasedRenderer.Rule(_fill_symbol(_hsl_color(h, s, l, alpha)))
            rule.setLabel(f"{label} · {date_str}")
            rule.setFilterExpression(filter_expr_fn(label, date_str))
            if label.startswith("NoData"):
                rule.setActive(False)
            root.appendChild(rule)


# ── Clear all existing layers ─────────────────────────────────────────────────
project = QgsProject.instance()
project.removeAllMapLayers()


# ── 1. Google Satellite (added first → sits at the bottom) ───────────────────
_GOOGLE_URI = (
    "type=xyz"
    "&url=https://mt1.google.com/vt/lyrs%3Ds%26x%3D%7Bx%7D%26y%3D%7By%7D%26z%3D%7Bz%7D"
    "&zmax=19&zmin=0"
)
sat_layer = QgsRasterLayer(_GOOGLE_URI, "Google Satellite", "wms")
if sat_layer.isValid():
    project.addMapLayer(sat_layer)
    print("Google Satellite layer added.")
else:
    print("[Warning] Could not load Google Satellite — check network access.")


# ── 2. DGT mask ───────────────────────────────────────────────────────────────
dgt_layer = QgsVectorLayer(DGT_GPKG, DGT_LAYER_NAME, "ogr")
if not dgt_layer.isValid():
    raise RuntimeError(f"Cannot load DGT mask layer:\n  {DGT_GPKG}")

dgt_layer.setRenderer(
    QgsSingleSymbolRenderer(
        _fill_symbol(_hsl_color(0, 0, 210), outline=True)   # light gray
    )
)
project.addMapLayer(dgt_layer)


# ── 3. Local predictions (optional) ───────────────────────────────────────────
pred_layer = None
if PRED_GPKG_LOCAL is not None:
    pred_layer = QgsVectorLayer(
        f"{PRED_GPKG_LOCAL}|layername={PRED_LAYER_NAME}",
        PRED_LAYER_NAME, "ogr",
    )
    if not pred_layer.isValid():
        raise RuntimeError(f"Cannot load predictions layer:\n  {PRED_GPKG_LOCAL}")

    label_dates = defaultdict(set)
    all_dates   = set()
    for feat in pred_layer.getFeatures():
        lbl      = feat["label"]
        date_val = feat["date"]
        if lbl is None or date_val is None:
            continue
        date_str = str(date_val).strip()
        if date_str:
            label_dates[str(lbl)].add(date_str)
            all_dates.add(date_str)

    sorted_dates = sorted(all_dates)
    n_local      = len(sorted_dates)
    date_rank    = {d: i / max(n_local - 1, 1) for i, d in enumerate(sorted_dates)}

    root = QgsRuleBasedRenderer.Rule(None)
    _build_date_rules(
        root,
        [(lbl, sorted(label_dates.get(lbl, []))) for lbl in ("Fires", "Cuts", "NoData")],
        date_rank,
        filter_expr_fn=lambda lbl, d: f'"label" = \'{lbl}\' AND "date" = \'{d}\'',
    )
    fallback = QgsRuleBasedRenderer.Rule(
        QgsFillSymbol.createSimple({"color": "#aaaaaa", "outline_style": "no"})
    )
    fallback.setLabel("(other)")
    fallback.setIsElse(True)
    root.appendChild(fallback)

    pred_layer.setRenderer(QgsRuleBasedRenderer(root))
    project.addMapLayer(pred_layer)
    print(f"Local predictions: {n_local} date(s): {sorted_dates}")


# ── 4. INCD predictions (optional) ────────────────────────────────────────────
incd_layer = None
if PRED_GPKG_INCD is not None:
    _tile_match     = re.search(r'(T\d{2}[A-Z]{3})', PRED_GPKG_INCD)
    _tile_name      = _tile_match.group(1) if _tile_match else "INCD"
    incd_layer_name = f"{_tile_name}_INCD_predictions"

    incd_layer = QgsVectorLayer(PRED_GPKG_INCD, incd_layer_name, "ogr")
    if not incd_layer.isValid():
        raise RuntimeError(f"Cannot load INCD predictions layer:\n  {PRED_GPKG_INCD}")

    incd_class_dates = defaultdict(set)
    incd_all_dates   = set()
    for feat in incd_layer.getFeatures():
        cid      = feat["class_id"]
        date_val = feat["date_iso"]
        if cid is None or date_val is None:
            continue
        date_str = str(date_val).strip()
        if date_str:
            incd_class_dates[int(cid)].add(date_str)
            incd_all_dates.add(date_str)

    sorted_incd_dates = sorted(incd_all_dates)
    n_incd            = len(sorted_incd_dates)
    incd_date_rank    = {d: i / max(n_incd - 1, 1) for i, d in enumerate(sorted_incd_dates)}

    # Build reverse lookup once so the lambda doesn't close over a loop variable
    _label_to_class_id = {v: k for k, v in INCD_CLASS_LABELS.items()}

    incd_root = QgsRuleBasedRenderer.Rule(None)
    _build_date_rules(
        incd_root,
        [(INCD_CLASS_LABELS[cid], sorted(incd_class_dates.get(cid, []))) for cid in (1, 2)],
        incd_date_rank,
        filter_expr_fn=lambda lbl, d: (
            f'"class_id" = {_label_to_class_id[lbl]} AND "date_iso" = \'{d}\''
        ),
    )
    incd_fallback = QgsRuleBasedRenderer.Rule(
        QgsFillSymbol.createSimple({"color": "#aaaaaa", "outline_style": "no"})
    )
    incd_fallback.setLabel("(other)")
    incd_fallback.setIsElse(True)
    incd_root.appendChild(incd_fallback)

    incd_layer.setRenderer(QgsRuleBasedRenderer(incd_root))
    project.addMapLayer(incd_layer)
    print(f"{incd_layer_name}: {n_incd} date(s): {sorted_incd_dates}")


# ── 5. Ardida 2023 – categorised by month (added last → on top) ──────────────
MONTH_NAMES = {
    1: 'Jan', 2: 'Feb', 3: 'Mar', 4:  'Apr',
    5: 'May', 6: 'Jun', 7: 'Jul', 8:  'Aug',
    9: 'Sep', 10: 'Oct', 11: 'Nov', 12: 'Dec',
}

ardida_layer = QgsVectorLayer(ARDIDA_SHP, "ardida_2023", "ogr")
if not ardida_layer.isValid():
    raise RuntimeError(f"Cannot load ardida layer:\n  {ARDIDA_SHP}")

months_present = set()
for feat in ardida_layer.getFeatures():
    val = feat["DH_Inicio"]
    if val is None:
        continue
    try:
        if hasattr(val, 'month'):
            months_present.add(val.month())   # QDate / QDateTime
        else:
            months_present.add(int(str(val).split('/')[0]))   # fallback: string M/D/YYYY
    except (IndexError, ValueError, AttributeError):
        pass

print(f"ardida_2023 months found: {sorted(months_present)}")

ardida_root = QgsRuleBasedRenderer.Rule(None)
for month in sorted(months_present):
    hue   = (month - 1) * 30          # Jan=0° … Dec=330°, evenly spaced
    color = _hsl_color(hue, 210, 130, 200)
    rule  = QgsRuleBasedRenderer.Rule(_fill_symbol(color, outline=True))
    rule.setLabel(MONTH_NAMES.get(month, str(month)))
    rule.setFilterExpression(
        f"\"DH_Inicio\" IS NOT NULL AND month(\"DH_Inicio\") = {month}"
    )
    ardida_root.appendChild(rule)

ardida_layer.setRenderer(QgsRuleBasedRenderer(ardida_root))
project.addMapLayer(ardida_layer)


# ── Zoom to predictions ───────────────────────────────────────────────────────
_zoom_layer = pred_layer or incd_layer
if _zoom_layer is not None:
    iface.setActiveLayer(_zoom_layer)
    iface.zoomToActiveLayer()
iface.mapCanvas().refresh()

print("Done.")
