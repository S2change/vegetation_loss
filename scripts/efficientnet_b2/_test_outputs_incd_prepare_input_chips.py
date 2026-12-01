"""
test_outputs_incd_prepare_input_chips.py

Splits 1280×1280 temporal composite GeoTIFFs into 25 non-overlapping 256×256
chips (5×5 grid) and writes them to C.TEST_PATH_A (before) and C.TEST_PATH_B
(after), ready for test.py.

Input composites:
    COMPOSITE_DIR/*_before.tif  and  *_after.tif
    Expected size: 1280×1280 pixels, bands already in B2→B12 order.

Output chip stems:  <composite_stem>_01 … _25
    _01 = top-left,  _05 = top-right,  _21 = bottom-left,  _25 = bottom-right

Usage:
    python test_outputs_incd_prepare_input_chips.py
"""

import shutil
from pathlib import Path
import rasterio
from rasterio.windows import Window

import configs as C

COMPOSITE_DIR = Path(r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\outputs_incd\local_composites_tifs")
COMPOSITE_DIR = Path(r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\outputs_incd\composite_tifs")
CHIP_SIZE = C.CHIP_SIZE   # 256
GRID      = 5             # 5×5 = 25 chips per 1280×1280 composite


def _clear_dir(path):
    path = Path(path)
    if path.exists():
        shutil.rmtree(path)
    path.mkdir(parents=True)


def _chip_pair(before_path, after_path, out_before, out_after):
    """Split one before/after composite pair into GRID×GRID chips and save."""
    stem = before_path.stem.replace("_before", "")
    with rasterio.open(before_path) as src_before, \
         rasterio.open(after_path)  as src_after:

        h, w = src_before.height, src_before.width
        expected = GRID * CHIP_SIZE
        if h != expected or w != expected:
            print(f"  [Warning] {stem}: expected {expected}×{expected}, got {h}×{w} — skipping.")
            return 0

        count = 0
        for row in range(GRID):
            for col in range(GRID):
                idx  = row * GRID + col + 1
                chip_stem = f"{stem}_{idx:02d}"
                win  = Window(col * CHIP_SIZE, row * CHIP_SIZE, CHIP_SIZE, CHIP_SIZE)

                for src, out_dir in [(src_before, out_before), (src_after, out_after)]:
                    data = src.read(window=win)
                    meta = src.meta.copy()
                    meta.update({
                        "height":    CHIP_SIZE,
                        "width":     CHIP_SIZE,
                        "transform": src.window_transform(win),
                    })
                    with rasterio.open(out_dir / f"{chip_stem}.tif", "w", **meta) as dst:
                        dst.write(data)
                        for i, desc in enumerate(src.descriptions, 1):
                            if desc:
                                dst.set_band_description(i, desc)
                count += 1

    return count


def main():
    out_before = Path(C.TEST_PATH_A)
    out_after  = Path(C.TEST_PATH_B)

    print(f"Clearing {out_before}")
    _clear_dir(out_before)
    print(f"Clearing {out_after}")
    _clear_dir(out_after)

    before_files = sorted(COMPOSITE_DIR.glob("*_before.tif"))
    print(f"Found {len(before_files)} composite(s) in {COMPOSITE_DIR}\n")

    total = 0
    for before_path in before_files:
        after_path = before_path.with_name(
            before_path.name.replace("_before.tif", "_after.tif")
        )
        if not after_path.exists():
            print(f"  [skip] no matching after file for {before_path.name}")
            continue
        stem = before_path.stem.replace("_before", "")
        n = _chip_pair(before_path, after_path, out_before, out_after)
        print(f"  {stem}: {n} chip pairs")
        total += n

    print(f"\nDone. {total} chip pairs written.")
    print(f"  before → {out_before}")
    print(f"  after  → {out_after}")


if __name__ == "__main__":
    main()
