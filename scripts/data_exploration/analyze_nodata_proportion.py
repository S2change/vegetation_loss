"""
analyze_nodata_proportion.py

For the 48 timestamp TIFs in reconstructed_tifs, computes per-timestamp
nodata statistics within the full tile grid (10 980 × 6 304 px).

Two types of nodata are distinguished:
  structural  — pixels outside the vector mask (nodata in EVERY timestamp;
                they will never have data regardless of orbit)
  temporal    — pixels inside the mask but nodata in this specific timestamp
                (partial orbit; could have data in another timestamp)

Outputs
-------
  Console table  : one row per timestamp
  nodata_proportion.csv  : same data, machine-readable
  nodata_proportion.png  : stacked-area plot
"""

import csv
import json
from datetime import date
from pathlib import Path

import numpy as np
import rasterio
import matplotlib.pyplot as plt
import matplotlib.dates as mdates

# ── Configuration ──────────────────────────────────────────────────────────────
TIFS_DIR   = Path(r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\reconstructed_tifs")
TIFS_DIR   = Path(r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\reconstructed_tifs_original")
NODATA_VAL = 65535

# ── Load metadata ──────────────────────────────────────────────────────────────
json_path = TIFS_DIR / 'layers_meta.json'
if not json_path.exists():
    raise FileNotFoundError(f"{json_path} not found.  Run the TIF creation script first.")

with open(json_path) as fj:
    meta = json.load(fj)   # ordered oldest → newest

n_ts = len(meta)
print(f"Found {n_ts} timestamps in {TIFS_DIR}\n")

# ── First pass: determine grid size and 'ever_valid' mask ──────────────────────
# ever_valid[row, col] = True if the pixel has real data in at least one timestamp.
# Pixels that are False in ever_valid are structural nodata (outside the mask).

print("Pass 1/2 — building structural-nodata mask …")
ever_valid = None   # allocated on first read

for idx, entry in enumerate(meta):
    tif_path = TIFS_DIR / entry['tif']
    print(f"  [{idx+1:>2}/{n_ts}] {entry['label']}", end='\r')
    with rasterio.open(tif_path) as src:
        band1 = src.read(1)   # (H, W) uint16  — band 1 sufficient for nodata mask
        if ever_valid is None:
            nrows, ncols = band1.shape
            n_total = nrows * ncols
            ever_valid = np.zeros((nrows, ncols), dtype=bool)
    ever_valid |= (band1 != NODATA_VAL)

n_structural = int((~ever_valid).sum())
n_mask_pixels = int(ever_valid.sum())   # pixels inside the vector mask
frac_structural = n_structural / n_total

print(f"\n\nGrid size : {ncols} × {nrows} = {n_total:,} pixels")
print(f"In mask   : {n_mask_pixels:,}  ({100*n_mask_pixels/n_total:.1f} %)")
print(f"Structural nodata (outside mask): "
      f"{n_structural:,}  ({100*frac_structural:.1f} %)\n")

# ── Second pass: per-timestamp nodata counts ───────────────────────────────────
print("Pass 2/2 — counting per-timestamp nodata …")

rows = []
for idx, entry in enumerate(meta):
    tif_path = TIFS_DIR / entry['tif']
    dt = date.fromisoformat(entry['label'].split()[0])
    print(f"  [{idx+1:>2}/{n_ts}] {entry['label']}", end='\r')

    with rasterio.open(tif_path) as src:
        band1 = src.read(1)

    nodata_mask = (band1 == NODATA_VAL)                 # all nodata
    temporal_mask = nodata_mask & ever_valid             # temporal nodata only

    n_nodata    = int(nodata_mask.sum())
    n_temporal  = int(temporal_mask.sum())
    n_valid     = n_total - n_nodata

    # ── E-W skew of valid pixels ───────────────────────────────────────────────
    # Sum valid pixels per column (axis=0 → shape ncols).  Uses only the
    # already-read band1 array so no extra I/O.  Column index is proportional
    # to easting, so the weighted mean column gives the E-W centre of valid data.
    valid_per_col = (~nodata_mask).sum(axis=0).astype(np.float64)   # (ncols,)
    if n_valid > 0:
        col_idx  = np.arange(ncols, dtype=np.float64)
        mean_col = np.dot(col_idx, valid_per_col) / n_valid
        # skew in [-0.5, +0.5]: >0 = east-biased, <0 = west-biased
        skew = (mean_col - ncols / 2.0) / ncols
    else:
        skew = 0.0

    rows.append({
        'date':               dt,
        'label':              entry['label'],
        'n_total':            n_total,
        'n_structural':       n_structural,
        'n_temporal_nodata':  n_temporal,
        'n_valid':            n_valid,
        'frac_nodata':        n_nodata    / n_total,
        'frac_structural':    n_structural / n_total,
        'frac_temporal':      n_temporal  / n_total,
        'frac_valid':         n_valid     / n_total,
        'frac_temporal_of_mask': n_temporal / max(n_mask_pixels, 1),
        'frac_valid_of_mask':    n_valid    / max(n_mask_pixels, 1),
        'ew_skew':            skew,
    })

print()

SKEW_THRESHOLD = 0.15   # same as check_partial_coverage.py

def ew_label(skew):
    if   skew >  SKEW_THRESHOLD: return 'east'
    elif skew < -SKEW_THRESHOLD: return 'west'
    else:                         return 'balanced'

# ── Console table ──────────────────────────────────────────────────────────────
hdr = (f"{'Date':<13}  {'Valid %':>8}  {'Valid%(mask)':>13}  "
       f"{'Temp ND %':>10}  {'EW skew':>8}  {'Orbit bias':>11}")
print(hdr)
print("-" * len(hdr))
for r in rows:
    print(f"{str(r['date']):<13}  {r['frac_valid']*100:>7.1f}%  "
          f"{r['frac_valid_of_mask']*100:>12.1f}%  "
          f"{r['frac_temporal']*100:>9.1f}%  "
          f"{r['ew_skew']:>+8.3f}  {ew_label(r['ew_skew']):>11}")

print(f"\nMean valid / total grid : {np.mean([r['frac_valid'] for r in rows])*100:.1f} %")
print(f"Mean valid / mask pixels: {np.mean([r['frac_valid_of_mask'] for r in rows])*100:.1f} %")

# ── Save CSV ───────────────────────────────────────────────────────────────────
csv_path = TIFS_DIR / 'nodata_proportion.csv'
fieldnames = ['date', 'label', 'n_total', 'n_valid', 'n_temporal_nodata',
              'n_structural', 'frac_valid', 'frac_temporal', 'frac_structural',
              'frac_valid_of_mask', 'frac_temporal_of_mask', 'ew_skew']
with open(csv_path, 'w', newline='') as fcsv:
    w = csv.DictWriter(fcsv, fieldnames=fieldnames, extrasaction='ignore')
    w.writeheader()
    for r in rows:
        w.writerow({k: (f'{v:.4f}' if isinstance(v, float) else v) for k, v in r.items()})
print(f"\nCSV saved → {csv_path}")

# ── Plot ───────────────────────────────────────────────────────────────────────
COLOUR = {'east': 'darkorange', 'west': 'forestgreen', 'balanced': 'steelblue'}

dates         = [r['date']                   for r in rows]
valid         = [r['frac_valid'] * 100       for r in rows]
temp          = [r['frac_temporal'] * 100    for r in rows]
struct        = [r['frac_structural'] * 100  for r in rows]
valid_of_mask = [r['frac_valid_of_mask']*100 for r in rows]
skews         = [r['ew_skew']                for r in rows]
pt_colours    = [COLOUR[ew_label(s)]         for s in skews]

fig, (ax1, ax2, ax3) = plt.subplots(3, 1, figsize=(13, 10), sharex=True)

# ── Panel 1: stacked area ─────────────────────────────────────────────────────
ax1.stackplot(dates,
              valid, temp, [struct[0]] * len(dates),
              labels=['Valid data', 'Temporal nodata (orbit / cloud)', 'Structural nodata (outside mask)'],
              colors=['steelblue', 'darkorange', 'lightgrey'],
              alpha=0.85)
ax1.set_ylabel('% of grid pixels')
ax1.set_ylim(0, 100)
ax1.legend(loc='upper right', fontsize=8)
ax1.grid(axis='y', alpha=0.3)
ax1.set_title(f'Nodata breakdown — {n_ts} timestamps', fontsize=11)

# ── Panel 2: valid % of mask, coloured by E-W orbit bias ─────────────────────
ax2.plot(dates, valid_of_mask, color='grey', lw=0.8, zorder=1)
ax2.scatter(dates, valid_of_mask, c=pt_colours, s=40, zorder=2)
ax2.axhline(np.mean(valid_of_mask), color='grey', ls='--', lw=0.8,
            label=f'mean {np.mean(valid_of_mask):.1f} %')
ax2.set_ylabel('Valid pixels\n(% of mask area)')
ax2.set_ylim(0, 105)
ax2.legend(fontsize=8)
ax2.grid(axis='y', alpha=0.3)
# Legend for point colours
from matplotlib.patches import Patch
ax2.legend(handles=[
    Patch(color='steelblue',   label='E-W balanced  → likely cloud'),
    Patch(color='darkorange',  label='East-biased orbit'),
    Patch(color='forestgreen', label='West-biased orbit'),
] + [plt.Line2D([0], [0], color='grey', ls='--',
                label=f'mean {np.mean(valid_of_mask):.1f} %')],
    fontsize=8, loc='lower right')

# ── Panel 3: E-W skew ─────────────────────────────────────────────────────────
ax3.axhline(0,                color='grey',        lw=0.5)
ax3.axhline( SKEW_THRESHOLD,  color='darkorange',  ls='--', lw=0.8,
             label=f'+{SKEW_THRESHOLD} (east threshold)')
ax3.axhline(-SKEW_THRESHOLD,  color='forestgreen', ls='--', lw=0.8,
             label=f'−{SKEW_THRESHOLD} (west threshold)')
ax3.plot(dates, skews, color='grey', lw=0.8, zorder=1)
ax3.scatter(dates, skews, c=pt_colours, s=40, zorder=2)
ax3.set_ylabel('E-W skew of valid pixels\n(+ = east,  − = west)')
ax3.set_ylim(-0.55, 0.55)
ax3.set_xlabel('Date')
ax3.legend(fontsize=8, loc='upper right')
ax3.grid(axis='y', alpha=0.3)

ax1.xaxis.set_major_formatter(mdates.DateFormatter('%Y-%m-%d'))
fig.autofmt_xdate(rotation=45)
plt.tight_layout()

png_path = TIFS_DIR / 'nodata_proportion.png'
plt.savefig(png_path, dpi=150, bbox_inches='tight')
print(f"Plot saved → {png_path}")
plt.show()
