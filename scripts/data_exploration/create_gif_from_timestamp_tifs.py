"""
create_gif_from_timestamp_tifs.py

Creates a GIF animation from the GeoTIFF files produced by
hdf5_chip_chunked_to_timestamp_tifs.py (or hdf5_to_tifs_for_qgis.py).

Each frame:
  - False-colour composite (bands 1, 2, 3 → R, G, B) with q2/q98 stretch
  - Nodata pixels (65535) shown in dark grey so they stand out
  - Yellow border rectangle marking the full tile extent, making
    partial-orbit frames immediately visible
  - Date label in the top-left corner <<<<<<< label

Usage
-----
    python create_gif_from_timestamp_tifs.py
"""

import json
from pathlib import Path

import numpy as np
import rasterio
from PIL import Image, ImageDraw, ImageFont

# ── Configuration ──────────────────────────────────────────────────────────────
TIFS_DIR     = Path(r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\reconstructed_tifs")
OUT_GIF      = TIFS_DIR / "timestamps_animation.gif"

SCALE        = 0.2 #15           # downsample factor: 10980/10 = 1098 px wide
FRAME_MS     = 3000 #400          # milliseconds per frame
NODATA_VAL   = 65535
NODATA_COLOR = (30, 30, 30) # dark grey for missing pixels
BORDER_COLOR = (255, 220, 0)# yellow border (marks full tile extent)
BORDER_WIDTH = 4
FONT_SIZE    = 24           # label font size in the downsampled image

# ── Read metadata ──────────────────────────────────────────────────────────────
json_path = TIFS_DIR / 'layers_meta.json'
if not json_path.exists():
    raise FileNotFoundError(
        f"{json_path} not found.\n"
        "Run hdf5_chip_chunked_to_timestamp_tifs.py first."
    )

with open(json_path) as fj:
    meta = json.load(fj)   # list ordered oldest → newest

print(f"Found {len(meta)} timestamps.  Output → {OUT_GIF}\n")

# ── Try to load a decent system font; fall back to PIL default ─────────────────
def _font(size):
    candidates = [
        r"C:\Windows\Fonts\arialbd.ttf",
        r"C:\Windows\Fonts\arial.ttf",
        r"C:\Windows\Fonts\DejaVuSans-Bold.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
    ]
    for path in candidates:
        try:
            return ImageFont.truetype(path, size)
        except (IOError, OSError):
            pass
    return ImageFont.load_default()

font = _font(FONT_SIZE)

# ── Build frames ───────────────────────────────────────────────────────────────
frames = []

for idx, entry in enumerate(meta):
    tif_path = TIFS_DIR / entry['tif']
    _parts = Path(entry['tif']).stem.split('_')
    clear_pixel_count_pt = int(_parts[-2])   # e.g. 57739583
    cloud_cover_pt       = int(_parts[-1])   # e.g. 2
    label    = entry['label'][0:10] + "  " + str(cloud_cover_pt) + " %"
    q_lo     = entry['q_lo']   # [r, g, b]
    q_hi     = entry['q_hi']   # [r, g, b]

    print(f"  [{idx+1:>2}/{len(meta)}] {label} …", end='\r')

    with rasterio.open(tif_path) as src:
        bands = src.read()   # (3, H, W) uint16

    H, W = bands.shape[1], bands.shape[2]
    nodata = np.any(bands == NODATA_VAL, axis=0)   # (H, W) bool

    # Stretch each band to [0, 255] using stored quantiles
    rgb = np.zeros((H, W, 3), dtype=np.uint8)
    for b in range(3):
        lo, hi  = float(q_lo[b]), float(q_hi[b])
        arr     = bands[b].astype(np.float32)
        stretched = np.clip((arr - lo) / max(hi - lo, 1.0), 0.0, 1.0)
        rgb[:, :, b] = (stretched * 255).astype(np.uint8)

    # Paint nodata pixels with a distinct dark grey
    rgb[nodata] = NODATA_COLOR

    # Downsample with LANCZOS for the valid area, NEAREST for nodata mask
    new_w = max(1, W // SCALE)
    new_h = max(1, H // SCALE)
    img   = Image.fromarray(rgb, mode='RGB').resize(
        (new_w, new_h), Image.LANCZOS
    )

    # ── Border rectangle marking the full tile extent ──────────────────────────
    draw = ImageDraw.Draw(img)
    bw   = BORDER_WIDTH
    draw.rectangle(
        [bw // 2, bw // 2, new_w - bw // 2 - 1, new_h - bw // 2 - 1],
        outline=BORDER_COLOR,
        width=bw,
    )

    # ── Date label ─────────────────────────────────────────────────────────────
    margin = bw + 4
    # Shadow for readability on any background
    draw.text((margin + 1, margin + 1), label, font=font, fill=(0, 0, 0))
    draw.text((margin,     margin),     label, font=font, fill=(255, 255, 255))

    frames.append(img)

print(f"\nBuilt {len(frames)} frames ({new_w} × {new_h} px each)")

# ── Save GIF ───────────────────────────────────────────────────────────────────
print(f"Saving GIF …")
frames[0].save(
    OUT_GIF,
    save_all=True,
    append_images=frames[1:],
    duration=FRAME_MS,
    loop=0,              # loop forever
    optimize=True,
)

size_mb = OUT_GIF.stat().st_size / 1e6
print(f"Done.  {OUT_GIF}  ({size_mb:.1f} MB)")
print(f"Tip: increase SCALE (e.g. 20) for a smaller file, "
      f"decrease FRAME_MS for faster playback.")
