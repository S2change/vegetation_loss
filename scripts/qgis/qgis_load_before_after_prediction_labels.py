import os
import random
import sys
from pathlib import Path
from PIL import Image
import numpy as np
import rasterio

# Set to False to only convert label PNGs to GeoTIFF (no QGIS required)
QGIS = False

if QGIS:
    # --- FILTER: select examples belonging to this vegetation-loss type ---
    # Set to any value in CLASS_GROUPING_NAMES, e.g. "Cuts" or "Fires"
    TYPE = "Cuts"
    from qgis.core import (QgsProject, QgsRasterLayer,
                           QgsMultiBandColorRenderer, QgsPalettedRasterRenderer,
                           QgsContrastEnhancement, QgsRasterBandStats)
    from qgis.utils import iface
    from PyQt5.QtGui import QColor

# --- NEW DIRECTORY FOR GEOTIFF LABELS ---
label_png_dir = r'C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\testing_data\label'
label_tif_dir = r'C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\testing_data\label_tif'
if not os.path.exists(label_tif_dir):
    os.makedirs(label_tif_dir)

# (Working directory and AAA_Configs logic remains same as your snippet)
import inspect
try:
    script_path = inspect.getfile(inspect.currentframe())
except:
    if QGIS:
        import console
        script_path = iface.mainWindow().findChild(console.console.PythonConsole).findChild(console.console_editor.EditorTabWidget).currentWidget().file_path()
    else:
        script_path = os.path.abspath(__file__)

working_dir = os.path.dirname(os.path.abspath(script_path))

# Load AAA_Configs
Test_im_pathA, Test_im_pathB, Test_det_path = None, None, None
CLASS_REMAP, CLASS_NAMES, CLASS_COLORS = None, {}, {}  # defaults; overwritten by exec below
with open(os.path.join(os.path.dirname(working_dir), 'AAA_Configs.py'), encoding='utf-8') as f:
    exec(f.read())

def resolve_path(base_dir, relative_path):
    if relative_path.startswith('.'):
        return os.path.normpath(os.path.join(base_dir, relative_path))
    return relative_path

Test_im_pathA = resolve_path(working_dir, Test_im_pathA)
Test_im_pathB = resolve_path(working_dir, Test_im_pathB)
Test_det_path = resolve_path(working_dir, Test_det_path)

# Resolve TYPE to the corresponding class ID from the loaded config (only needed for QGIS steps)
if QGIS:
    type_class_id = next((k for k, v in CLASS_NAMES.items() if v == TYPE), None)
    if type_class_id is None:
        raise ValueError(f"TYPE='{TYPE}' not found in CLASS_NAMES: {CLASS_NAMES}")

# --- HELPER FUNCTIONS ---

def convert_png_to_geotiff(filenames, png_dir, ref_tif_dir, output_dir):
    """
    Reads PNG labels and Prediction TIFs to create new GeoTIFF labels
    with embedded spatial metadata.
    """
    print("Converting labels to GeoTIFF...")
    total_counts = np.zeros(256, dtype=np.int64)

    for item in filenames:
        stem = os.path.splitext(item['filename'])[0]
        png_path = os.path.join(png_dir, f"{stem}.png")
        ref_path = os.path.join(ref_tif_dir, f"{stem}.tif")
        out_path = os.path.join(output_dir, f"{stem}.tif")

        label_data = np.array(Image.open(png_path))
        if CLASS_REMAP is not None:
            remapped = np.zeros(label_data.shape, dtype=np.uint8)
            in_range = label_data < len(CLASS_REMAP)
            remapped[in_range] = CLASS_REMAP[label_data[in_range]]
            label_data = remapped

        total_counts += np.bincount(label_data.ravel(), minlength=256)

        if not os.path.exists(out_path):  # Skip if already converted
            with rasterio.open(ref_path) as ref:
                meta = ref.meta.copy()
                # Ensure it's 1-band Byte data
                meta.update(driver='GTiff', dtype='uint8', count=1, compress='lzw')
                with rasterio.open(out_path, 'w', **meta) as dest:
                    dest.write(label_data.astype('uint8'), 1)

    print("Label pixel counts (across all files):")
    for v, c in enumerate(total_counts):
        if c > 0:
            print(f"  {v}: {c:,}")


def get_comparison_rankings(pred_folder, label_folder, type_class_id):
    results = []
    pred_files = [f for f in os.listdir(pred_folder) if f.endswith('.tif')]
    for f_name in pred_files:
        stem = os.path.splitext(f_name)[0]
        label_path = os.path.join(label_folder, f"{stem}.png")
        pred_path = os.path.join(pred_folder, f_name)
        if not os.path.exists(label_path): continue
        with rasterio.open(pred_path) as p_src:
            pred_arr = p_src.read(1)
        label_arr = np.array(Image.open(label_path))
        if CLASS_REMAP is not None:
            label_arr = CLASS_REMAP[label_arr].astype(np.uint8)
        mask = (label_arr == type_class_id)
        total_type_pixels = np.sum(mask)
        if total_type_pixels == 0:
            continue  # skip tiles with no pixels of the selected type
        acc = np.sum((pred_arr == type_class_id) & mask) / total_type_pixels * 100
        results.append({'filename': f_name, 'accuracy': acc, 'non_zero_pixels': int(total_type_pixels)})
    return results

def select_stratified_samples(results):
    sorted_acc = sorted(results, key=lambda x: x['accuracy'])
    n = len(sorted_acc)
    tiers = [sorted_acc[:n//3], sorted_acc[n//3 : 2*n//3], sorted_acc[2*n//3:]]
    final_selection = []
    for tier in tiers:
        tier_sorted = sorted(tier, key=lambda x: x['non_zero_pixels'])
        m = len(tier_sorted)
        final_selection.extend(random.sample(tier_sorted[:m//2], min(2, m//2)))
        final_selection.extend(random.sample(tier_sorted[m//2:], min(2, m-m//2)))
    return final_selection

if QGIS:
    def _contrast_enhancement(provider, band):
        """Stretch a single band to mean ± 2 × stddev."""
        stats = provider.bandStatistics(band, QgsRasterBandStats.All)
        ce = QgsContrastEnhancement(provider.dataType(band))
        ce.setContrastEnhancementAlgorithm(QgsContrastEnhancement.StretchToMinimumMaximum)
        ce.setMinimumValue(stats.mean - 2.0 * stats.stdDev)
        ce.setMaximumValue(stats.mean + 2.0 * stats.stdDev)
        return ce

    def load_layers_to_group(folder_path, filenames, group_name, RGB=True, position=None):
        root = QgsProject.instance().layerTreeRoot()
        group = root.findGroup(group_name)
        if not group:
            group = root.insertGroup(0, group_name) if position == 0 else root.addGroup(group_name)

        for item in filenames:
            # Now everything is a .tif
            f_name = f"{os.path.splitext(item['filename'])[0]}.tif"
            path = os.path.join(folder_path, f_name)
            layer = QgsRasterLayer(path, f_name)

            if layer.isValid():
                QgsProject.instance().addMapLayer(layer, False)
                group.addLayer(layer)

                if RGB and layer.bandCount() >= 5:
                    dp = layer.dataProvider()
                    renderer = QgsMultiBandColorRenderer(dp, 3, 8, 9)
                    renderer.setRedContrastEnhancement(_contrast_enhancement(dp, 3))
                    renderer.setGreenContrastEnhancement(_contrast_enhancement(dp, 8))
                    renderer.setBlueContrastEnhancement(_contrast_enhancement(dp, 9))
                    layer.setRenderer(renderer)
                else:
                    # Paletted Symbology for discrete values (driven by AAA_Configs)
                    class_map = {
                        v: {'color': QColor(*CLASS_COLORS[v]), 'label': CLASS_NAMES[v]}
                        for v in CLASS_NAMES
                    }
                    classes = [QgsPalettedRasterRenderer.Class(v, c['color'], c['label']) for v, c in class_map.items()]
                    layer.setRenderer(QgsPalettedRasterRenderer(layer.dataProvider(), 1, classes))

                layer.triggerRepaint()

# --- EXECUTION ---
# 1. Convert ALL label PNGs that have a matching prediction TIF (skips already-converted files)
all_label_filenames = [
    {'filename': f}
    for f in os.listdir(label_png_dir)
    if f.endswith('.png')
    and os.path.exists(os.path.join(Test_det_path, os.path.splitext(f)[0] + '.tif'))
]
convert_png_to_geotiff(all_label_filenames, label_png_dir, Test_det_path, label_tif_dir)

if QGIS:
    # 2. Get stats and select 12 for TYPE
    all_stats = get_comparison_rankings(Test_det_path, label_png_dir, type_class_id)
    selected_filenames = select_stratified_samples(all_stats)

    # 3. Load to QGIS
    QgsProject.instance().clear()
    load_layers_to_group(Test_im_pathB, selected_filenames, 'after')
    load_layers_to_group(Test_im_pathA, selected_filenames, 'before')
    load_layers_to_group(label_tif_dir, selected_filenames, 'label', RGB=False, position=0)
    load_layers_to_group(Test_det_path, selected_filenames, 'prediction', RGB=False, position=0)

    print("Layers loaded into QGIS:)")

    iface.mapCanvas().refresh()