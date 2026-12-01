"""
qgis_ref_datasets_overall_describe.py

Analyse the harmonised vegetation-loss reference dataset by Portuguese district.
Steps:
  1. Load source GPKG, keep Data0 / Data1 / Chg_type, drop rows with NULL dates.
  2. Intersect with district boundaries (splits polygons crossing district borders).
  3. Build 'Tipo' layer  — area (ha) per type (corte / fogo / outro) per district.
  4. Build 'Anos' layer  — area (ha) per time period per district.
Both layers get a graduated fill (choropleth by total area) and a pie-chart diagram.

Run inside the QGIS Python console.
"""

from collections import defaultdict
from datetime import date, timedelta
import time

# ── Debug logging (flushed to disk so we can see the last step reached ─────────
#    even if QGIS crashes hard with no report) ──────────────────────────────────
LOG_PATH = r"C:\Users\mlc\Downloads\temp\repos\vegetation_loss\scripts\data_exploration\explore_ref_dataset\_debug_log.txt"
with open(LOG_PATH, "w", encoding="utf-8") as _f:
    _f.write(f"[{time.strftime('%H:%M:%S')}] === run start ===\n")

def log(msg):
    line = f"[{time.strftime('%H:%M:%S')}] {msg}"
    print(line)
    with open(LOG_PATH, "a", encoding="utf-8") as _f:
        _f.write(line + "\n")

# PyQGIS ownership pitfall: QgsPieDiagram / QgsDiagramSettings / etc. built as
# locals in set_pie_chart() can be garbage-collected by Python once the
# function returns, even though the layer only got a raw pointer to them on
# the C++ side. The dangling pointer then crashes on the next async canvas
# repaint (no Python frame in the trace, since Python already returned).
# Keeping a global reference prevents GC from reclaiming them.
#
# IMPORTANT: the QGIS console re-runs this script in the SAME persistent
# namespace each time, so on a rerun the *previous* run's layers are still
# registered in the project when the script starts. If we reset this list to
# a fresh [] here, the old layers' diagram objects drop to a zero refcount and
# get GC'd immediately — while still referenced by those old layers — and the
# subsequent QgsProject.instance().clear() below then crashes touching a
# dangling pointer. So: reuse the list across reruns, and only release its
# (now safely orphaned) contents right after clear() has removed the old
# layers that depended on them.
_KEEP_ALIVE = globals().get('_KEEP_ALIVE', [])

from qgis.core import (
    Qgis,
    QgsProject,
    QgsVectorLayer,
    QgsField,
    QgsFeature,
    QgsSpatialIndex,
    QgsGraduatedSymbolRenderer,
    QgsRendererRange,
    QgsSymbol,
    QgsStyle,
    QgsDiagramLayerSettings,
    QgsPieDiagram,
    QgsDiagramSettings,
    QgsSingleCategoryDiagramRenderer,
    QgsPalLayerSettings,
    QgsVectorLayerSimpleLabeling,
)
from qgis.PyQt.QtCore import QVariant, QSizeF
from qgis.PyQt.QtGui import QColor
import processing

# ── Paths ──────────────────────────────────────────────────────────────────────
GPKG_PATH = (
    r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\harmonized"
    r"\Export_generation\Results\Merged_harmonized_layers"
    r"\all_harmonized_merged.gpkg"
)
DISTRICTS_PATH = (
    r"C:/Users/mlc/Downloads/temp/test_tif_to_hdf5"
    r"/S2_orbits_tiles/Continente_CAOP2025.gpkg|layername=cont_distritos"
)

# If True, save a bar plot of total area per year class (summed across all
# 'distrito' rows in the 'Anos' attribute table) to PLOT_PATH.
PLOT_AREA_YEARS = True
PLOT_PATH = r"C:\Users\mlc\Downloads\temp\repos\vegetation_loss\scripts\data_exploration\explore_ref_dataset\area_por_ano.png"

# ── Year classes for the 'Anos' layer ───────────────────────────────────────────
# Edit this list to change the time-period buckets — everything else (field
# creation, aggregation, layer build, pie-chart colours) derives from it.
# Each entry: (field_name, start_year_inclusive_or_None, end_year_exclusive_or_None, color)
# A feature's mid-date (between Data0/Data1) falls into the first bucket where
# start_year <= mid.year < end_year (None on either side means unbounded).
YEAR_CLASSES = [
    ('y_y2019',     None, 2020, '#2166ac'),
    ('y2020', 2020, 2021, '#74add1'),
    ('y2021_2022', 2021, 2023, '#fdae61'),
    ('y2023_2025', 2023, None, '#d73027'),
]

# ── Area classes for the choropleth fill (total_ha) ─────────────────────────────
# Interior break points, in hectares. N breaks produce N+1 classes:
# [0, b0), [b0, b1), ..., [bN-1, max].
CLASSES_HA = [250, 750, 1500, 2000]

# ── Tipo classes for the 'Tipo' layer ───────────────────────────────────────────
# If True, 'fogo' (fire) rows are discarded entirely: no 'fogo_ha' field is
# created, and their area is excluded from total_ha (not reclassified as
# 'outro') — the rows are skipped before either the Tipo or Anos aggregation,
# so 'Anos' totals lose that area too.
IGNORE_FOGO = True

# Each entry: (field_name, color, label). Edit to change which types exist,
# their colours, or their pie-chart/legend labels.
TIPO_CLASSES = [
    ('fogo_ha',  '#e05c1a', 'Fogo'),
    ('corte_ha', '#3a8f3a', 'Corte'),
    ('outro_ha', '#8080ff', 'Outro'),
]
if IGNORE_FOGO:
    TIPO_CLASSES = [c for c in TIPO_CLASSES if c[0] != 'fogo_ha']

# ── New clean project ──────────────────────────────────────────────────────────
log("BP0: clearing project")
QgsProject.instance().clear()
_KEEP_ALIVE.clear()  # old layers (and whatever they depended on) are gone now — safe to release
log("BP0b: keep-alive list released")

# ── 1 & 2: Load source, filter NULL dates, retain needed fields ────────────────
log("BP1: loading source layer")
src_layer = QgsVectorLayer(GPKG_PATH, "source", "ogr")
assert src_layer.isValid(), f"Cannot open {GPKG_PATH}"
log("BP2: source layer valid, setting subset string")
src_layer.setSubsetString('"Data0" IS NOT NULL AND "Data1" IS NOT NULL')
log("BP3: subset string set, running retainfields")

filtered = processing.run("native:retainfields", {
    'INPUT': src_layer,
    'FIELDS': ['Data0', 'Data1', 'Chg_type'],
    'OUTPUT': 'memory:',
})['OUTPUT']
log(f"BP4: retainfields done, {filtered.featureCount()} features after NULL filter")

# ── 3: Load districts and build spatial index ──────────────────────────────────
log("BP5: loading districts")
districts = QgsVectorLayer(DISTRICTS_PATH, "districts", "ogr")
assert districts.isValid(), f"Cannot open {DISTRICTS_PATH}"
log(f"BP6: districts valid, {districts.featureCount()} features")

dist_feats = {f.id(): f for f in districts.getFeatures()}
log(f"BP7: dist_feats dict built ({len(dist_feats)} entries)")
dist_index = QgsSpatialIndex()
for f in dist_feats.values():
    dist_index.insertFeature(f)
log("BP8: spatial index built")

# Build geometry dict per district (merge parts if a district has multiple features)
geom_by_dist = {}
for f in dist_feats.values():
    d = f['distrito']
    geom_by_dist[d] = (geom_by_dist[d].combine(f.geometry())
                       if d in geom_by_dist else f.geometry())
log(f"BP9: geom_by_dist built ({len(geom_by_dist)} districts)")

# ── Helpers ────────────────────────────────────────────────────────────────────
def to_pydate(val):
    """Convert QDate or ISO string to Python date."""
    if val is None:
        return None
    from qgis.PyQt.QtCore import QDate as _QD
    if isinstance(val, _QD):
        return date(val.year(), val.month(), val.day())
    s = str(val)[:10]
    return date(int(s[0:4]), int(s[5:7]), int(s[8:10]))

def find_distrito(geom):
    """Return the distrito whose geometry contains the centroid of geom."""
    if not geom.isGeosValid():
        geom = geom.makeValid()
    centroid = geom.centroid()
    for fid in dist_index.intersects(centroid.boundingBox()):
        if dist_feats[fid].geometry().contains(centroid):
            return dist_feats[fid]['distrito']
    return None

def classify_year(mid_date):
    """Return the YEAR_CLASSES field name whose bucket mid_date falls into."""
    for fn, start, end, _ in YEAR_CLASSES:
        if (start is None or mid_date.year >= start) and (end is None or mid_date.year < end):
            return fn
    return None

def year_class_label(start, end):
    """Human-readable label for a YEAR_CLASSES (start, end) pair."""
    if start is None:
        return f"< {end}"
    if end is None:
        return f"≥ {start}"
    return f"{start}" if end - start == 1 else f"{start}–{end - 1}"

# ── Aggregate data via centroid lookup (no intersection needed) ────────────────
log("BP10: starting aggregation loop")
tipo = defaultdict(lambda: {fn: 0.0 for fn, *_ in TIPO_CLASSES})
anos = defaultdict(lambda: {fn: 0.0 for fn, *_ in YEAR_CLASSES})
n_unmatched = 0

for _i, feat in enumerate(filtered.getFeatures()):
    if _i % 2000 == 0:
        log(f"  BP10.{_i}: processing feature index {_i} (fid={feat.id()})")
    dist = find_distrito(feat.geometry())
    if dist is None:
        n_unmatched += 1
        continue

    src = (feat['Chg_type'] or '').strip().lower()
    if IGNORE_FOGO and 'fogo' in src:
        continue  # discard 'fogo' rows entirely — excluded from Tipo AND Anos

    ha  = feat.geometry().area() / 10000.0

    # Tipo — substring match, since 'Chg_type' values aren't always exact tokens
    if 'corte' in src:
        tipo[dist]['corte_ha'] += ha
    elif 'fogo' in src:
        tipo[dist]['fogo_ha'] += ha
    else:
        tipo[dist]['outro_ha'] += ha

    # Anos — mid-date between Data0 and Data1
    d0 = to_pydate(feat['Data0'])
    d1 = to_pydate(feat['Data1'])
    if d0 and d1:
        md = d0 + timedelta(days=(d1 - d0).days // 2)
        fn = classify_year(md)
        if fn:
            anos[dist][fn] += ha

log(f"BP11: aggregation loop done, n_unmatched={n_unmatched}")
if n_unmatched:
    print(f"  Warning: {n_unmatched} features had no matching district (centroid outside all districts)")

# ── Helper: build a memory polygon layer from an aggregation dict ──────────────
def build_layer(name, crs, value_fields, data_dict):
    """
    value_fields : list of (field_name, QVariant.type)
    data_dict    : {distrito: {field_name: value, ...}}
    Returns a memory layer with 'distrito', all value fields, and 'total_ha'.
    """
    vl = QgsVectorLayer(f"Polygon?crs={crs.authid()}", name, "memory")
    pr = vl.dataProvider()
    all_fields = [QgsField('distrito', QVariant.String)]
    for fn, ft in value_fields:
        all_fields.append(QgsField(fn, ft))
    all_fields.append(QgsField('total_ha', QVariant.Double))
    pr.addAttributes(all_fields)
    vl.updateFields()

    feats = []
    for dist, geom in geom_by_dist.items():
        d    = data_dict.get(dist, {})
        vals = [round(d.get(fn, 0.0), 2) for fn, _ in value_fields]
        f = QgsFeature(vl.fields())
        f.setGeometry(geom)
        f.setAttributes([dist] + vals + [round(sum(vals), 2)])
        feats.append(f)
    pr.addFeatures(feats)
    return vl

crs = filtered.crs()

if IGNORE_FOGO:
    # With fogo discarded, TIPO_CLASSES collapses to just corte/outro — not
    # worth a whole extra layer, so skip building 'Tipo' altogether.
    tipo_layer = None
    log("BP12: IGNORE_FOGO=True — skipping tipo_layer entirely")
else:
    log("BP12: building tipo_layer")
    tipo_layer = build_layer(
        "Tipo", crs,
        [(fn, QVariant.Double) for fn, *_ in TIPO_CLASSES],
        tipo,
    )
    log("BP13: tipo_layer built")

log("BP14: building anos_layer")
anos_layer = build_layer(
    "Anos", crs,
    [(fn, QVariant.Double) for fn, *_ in YEAR_CLASSES],
    anos,
)
log("BP15: anos_layer built")

# ── Add to project FIRST, while layers are still unstyled ──────────────────────
# NOTE: adding a layer that already has a diagram renderer + graduated renderer
# set crashes QGIS 3.44 (access violation inside
# QgsDefaultVectorLayerLegend::createLayerTreeModelLegendNodes, which wraps the
# diagram renderer in a QgsStackedDiagramRenderer while building the layer's
# initial legend nodes). Adding the bare layer first and styling it afterwards
# avoids that synchronous legend-build code path.
if tipo_layer is not None:
    log("BP16: adding tipo_layer to project (unstyled)")
    QgsProject.instance().addMapLayer(tipo_layer)
    log("BP17: tipo_layer added")
else:
    log("BP16: skipping tipo_layer add (IGNORE_FOGO=True)")

log("BP18: adding anos_layer to project (unstyled)")
QgsProject.instance().addMapLayer(anos_layer)
log("BP19: anos_layer added")

# ── Symbology: graduated fill by total area ────────────────────────────────────
def set_graduated(layer, field='total_ha', breaks=None, ramp_name='YlOrRd'):
    """Fixed-break choropleth. `breaks` (default CLASSES_HA) are the interior
    break points in hectares; N breaks produce N+1 classes covering
    [0, b0), [b0, b1), ..., [bN-1, data_max]."""
    breaks = list(breaks if breaks is not None else CLASSES_HA)
    values = [f[field] for f in layer.getFeatures()]
    data_max = max(values) if values else breaks[-1]
    bounds = [0.0] + breaks + [max(data_max, breaks[-1]) + 1]

    ramp = QgsStyle.defaultStyle().colorRamp(ramp_name)
    n = len(bounds) - 1
    ranges = []
    for i in range(n):
        lo, hi = bounds[i], bounds[i + 1]
        pos = i / (n - 1) if n > 1 else 0.5
        color = ramp.color(pos) if ramp else QColor('grey')
        symbol = QgsSymbol.defaultSymbol(layer.geometryType())
        symbol.setColor(color)
        label = f"> {lo:g} ha" if i == n - 1 else f"{lo:g} – {hi:g} ha"
        ranges.append(QgsRendererRange(lo, hi, symbol, label))

    layer.setRenderer(QgsGraduatedSymbolRenderer(field, ranges))

if tipo_layer is not None:
    log("BP20: setting graduated renderer on tipo_layer")
    set_graduated(tipo_layer)
log("BP21: setting graduated renderer on anos_layer")
set_graduated(anos_layer)
log("BP22: graduated renderers done")

# ── Legend label: one explanatory label on the most "balanced" pie ─────────────
def add_pie_legend_label(layer, fields, colors, labels):
    """Attach a single legend-style text label — one line per category, with
    a colour swatch matching the pie slice — to whichever feature's pie chart
    has the most even split across categories. That's the pie where every
    colour is clearly visible, so a viewer can read the colour meanings off
    it without needing to open the Layers panel legend."""
    best_fid, best_spread = None, None
    n = len(fields)
    for feat in layer.getFeatures():
        vals = [feat[fn] or 0.0 for fn in fields]
        total = sum(vals)
        if total <= 0:
            continue
        shares = [v / total for v in vals]
        mean = 1.0 / n
        spread = sum((share - mean) ** 2 for share in shares)
        if best_spread is None or spread < best_spread:
            best_spread, best_fid = spread, feat.id()

    if best_fid is None:
        log(f"  (no feature with data — skipping legend label on {layer.name()})")
        return

    pr = layer.dataProvider()
    pr.addAttributes([QgsField('legend_txt', QVariant.String)])
    layer.updateFields()
    idx = layer.fields().indexOf('legend_txt')

    legend_html = '<br/>'.join(
        f"<span style='color:{color}'>●</span> {label}"
        for label, color in zip(labels, colors)
    )
    layer.startEditing()
    layer.changeAttributeValue(best_fid, idx, legend_html)
    layer.commitChanges()

    pal = QgsPalLayerSettings()
    pal.fieldName = 'legend_txt'
    pal.isExpression = False
    pal.placement = Qgis.LabelPlacement.OverPoint
    pal.xOffset, pal.yOffset = 0, 14  # push below the pie so it doesn't overlap
    pal.offsetUnits = Qgis.RenderUnit.Millimeters

    fmt = pal.format()
    fmt.setSize(9)
    fmt.setAllowHtmlFormatting(True)
    pal.setFormat(fmt)

    # QgsVectorLayerSimpleLabeling(pal) copies `pal` by value and
    # layer.setLabeling() then takes sole ownership of that copy — no shared
    # ownership with anything else, so (unlike the diagram renderer) this
    # doesn't need to go in _KEEP_ALIVE.
    layer.setLabeling(QgsVectorLayerSimpleLabeling(pal))
    layer.setLabelsEnabled(True)

# ── Symbology: pie chart diagram ───────────────────────────────────────────────
def set_pie_chart(layer, fields, colors, labels=None, size_mm=15):
    labels = list(labels) if labels is not None else list(fields)

    s = QgsDiagramSettings()
    s.categoryAttributes = fields
    s.categoryColors     = [QColor(c) for c in colors]
    s.categoryLabels     = labels
    s.size               = QSizeF(size_mm, size_mm)
    try:
        s.sizeType = QgsDiagramSettings.MM          # QGIS < 3.38
    except AttributeError:
        s.sizeType = Qgis.RenderUnit.Millimeters    # QGIS >= 3.38
    s.enabled            = True
    s.minimumSize        = 0
    s.penWidth           = 0.5
    s.penColor           = QColor('white')

    diagram = QgsPieDiagram()
    renderer = QgsSingleCategoryDiagramRenderer()
    renderer.setDiagram(diagram)
    renderer.setDiagramSettings(s)

    dls = QgsDiagramLayerSettings()
    try:
        placement = QgsDiagramLayerSettings.Placement.OverPoint  # QGIS >= 3.38
    except AttributeError:
        placement = QgsDiagramLayerSettings.OverPoint
    try:
        dls.setPlacement(placement)                              # QGIS >= 3.38
    except AttributeError:
        dls.setPlacementType(placement)
    # NOTE: deliberately NOT calling dls.setRenderer(renderer) here. Both
    # QgsDiagramLayerSettings.setRenderer() and QgsVectorLayer.setDiagramRenderer()
    # take ownership of the QgsDiagramRenderer pointer they're given (each
    # deletes it in its own destructor). Passing the same `renderer` to both
    # gives it two owners -> double-free/access-violation whenever the second
    # owner is destroyed (this was the cause of every diagram-related QGIS
    # crash seen so far). The layer's own setDiagramRenderer() below is the
    # only place this needs to be registered.

    layer.setDiagramRenderer(renderer)
    layer.setDiagramLayerSettings(dls)

    # Keep Python references alive for the project's lifetime — see note at
    # _KEEP_ALIVE definition.
    _KEEP_ALIVE.extend([diagram, s, renderer, dls])

    add_pie_legend_label(layer, fields, colors, labels)

# Tipo: colors/labels come straight from TIPO_CLASSES
if tipo_layer is not None:
    log("BP23: setting pie chart on tipo_layer")
    set_pie_chart(tipo_layer,
                  [fn for fn, *_ in TIPO_CLASSES],
                  [c for _, c, _ in TIPO_CLASSES],
                  labels=[lbl for *_, lbl in TIPO_CLASSES])
    log("BP24: pie chart set on tipo_layer")

# Anos: colors come straight from YEAR_CLASSES; labels derived from the
# start/end years so they stay in sync with YEAR_CLASSES automatically.
log("BP25: setting pie chart on anos_layer")
set_pie_chart(anos_layer,
              [fn for fn, *_ in YEAR_CLASSES],
              [c for *_, c in YEAR_CLASSES],
              labels=[year_class_label(start, end) for _, start, end, _ in YEAR_CLASSES])
log("BP26: pie chart set on anos_layer")

# ── Optional: bar plot of total area per year class ─────────────────────────────
def plot_area_by_year(layer, fields, labels, colors, out_path):
    """Bar plot of total area (summed across all 'distrito' rows) per year
    class, read straight from the layer's attribute table. Saves a PNG."""
    totals = [0.0] * len(fields)
    for feat in layer.getFeatures():
        for i, fn in enumerate(fields):
            totals[i] += feat[fn] or 0.0

    import matplotlib
    matplotlib.use('Agg')  # headless — don't touch QGIS's own Qt event loop
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(figsize=(8, 5))
    ax.bar(labels, totals, color=colors)
    ax.set_xlabel('Anos')
    ax.set_ylabel('Área (ha)')
    ax.set_title('Área de referência para cortes por ano (ha)')
    for i, v in enumerate(totals):
        ax.text(i, v, f"{v:,.0f}", ha='center', va='bottom')
    fig.tight_layout()
    fig.savefig(out_path, dpi=150)
    plt.close(fig)

if PLOT_AREA_YEARS:
    log("BP26b: plotting total area per year class")
    plot_area_by_year(
        anos_layer,
        [fn for fn, *_ in YEAR_CLASSES],
        [year_class_label(start, end) for _, start, end, _ in YEAR_CLASSES],
        [c for *_, c in YEAR_CLASSES],
        PLOT_PATH,
    )
    log(f"BP26c: plot saved to {PLOT_PATH}")

_added_layers = "'Anos'" if tipo_layer is None else "'Tipo' and 'Anos'"
log(f"BP27: DONE — layers {_added_layers} added to the project.")
