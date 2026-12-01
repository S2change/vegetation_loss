"""
inspect_hdf5_structure.py

Prints a structured summary of a CNCA-format Sentinel-2 HDF5 tile file
suitable for inclusion in a technical report (bullet-list style).

Reported items
--------------
- File size
- Root-level and group attributes (CRS, projection, etc.)
- Every dataset: shape, dtype, chunk layout, compression, fill / NoData value
- Temporal coverage: number of timestamps, date range
- Spatial layout: pixel count, NoData sentinel, NoData fraction in spectral data
- Band information

Usage
-----
    python inspect_hdf5_structure.py          # uses TILE / HDF5_PATH below
"""

import os
from datetime import datetime, timezone

import h5py
import numpy as np

# ── Configure ─────────────────────────────────────────────────────────────────
TILE      = "T29SNB"
HDF5_PATH = os.path.join(r"H:\outputs_ROI\hdf5", TILE, "hdf5", TILE + ".h5")

NODATA_VAL = 65535   # uint16 sentinel used in spectral bands

# ── Helpers ───────────────────────────────────────────────────────────────────

def _ts_to_date(ts_ms):
    return datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")


def _fmt_size(n_bytes):
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n_bytes < 1024:
            return f"{n_bytes:.1f} {unit}"
        n_bytes /= 1024
    return f"{n_bytes:.1f} PB"


def _attrs_str(attrs):
    d = dict(attrs)
    if not d:
        return "(none)"
    parts = []
    for k, v in d.items():
        if isinstance(v, (bytes, np.bytes_)):
            v = v.decode(errors="replace")
        elif isinstance(v, np.ndarray) and v.size < 6:
            v = v.tolist()
        elif isinstance(v, np.ndarray):
            v = f"array shape={v.shape} dtype={v.dtype}"
        parts.append(f"{k}={v!r}")
    return "  |  ".join(parts)


# ── Open file ─────────────────────────────────────────────────────────────────
file_size = os.path.getsize(HDF5_PATH)
print(f"\n{'='*70}")
print(f"HDF5 STRUCTURE REPORT — {os.path.basename(HDF5_PATH)}")
print(f"{'='*70}")
print(f"\n• File path : {HDF5_PATH}")
print(f"• File size : {_fmt_size(file_size)}")

with h5py.File(HDF5_PATH, "r") as f:

    # ── Root attributes ───────────────────────────────────────────────────────
    root_attrs = dict(f.attrs)
    print(f"\n• Root-level attributes")
    if root_attrs:
        for k, v in root_attrs.items():
            if isinstance(v, (bytes, np.bytes_)):
                v = v.decode(errors="replace")
            print(f"    - {k}: {v}")
    else:
        print("    (none)")

    # ── Collect all datasets ──────────────────────────────────────────────────
    datasets = {}

    def _visit(name, obj):
        if isinstance(obj, h5py.Group) and dict(obj.attrs):
            print(f"\n• Group '{name}' attributes: {_attrs_str(obj.attrs)}")
        if isinstance(obj, h5py.Dataset):
            datasets[name] = obj

    f.visititems(_visit)

    # ── Dataset table ─────────────────────────────────────────────────────────
    print(f"\n{'='*70}")
    print("DATASETS")
    print(f"{'='*70}")

    # Find the main spectral cube (3-D, 10 bands)
    spectral_name = None
    for name, ds in datasets.items():
        if ds.ndim == 3 and ds.shape[1] == 10:
            spectral_name = name
            break

    for name, ds in sorted(datasets.items()):
        tag = " ← spectral cube" if name == spectral_name else ""
        print(f"\n  [{name}]{tag}")
        print(f"    - Shape      : {ds.shape}")
        print(f"    - Dtype      : {ds.dtype}")
        print(f"    - Chunks     : {ds.chunks}")
        cmp = ds.compression or "none"
        lvl = ds.compression_opts
        print(f"    - Compression: {cmp}" + (f" (level {lvl})" if lvl is not None else ""))
        fill = ds.fillvalue
        print(f"    - Fill value : {fill}")
        attrs = dict(ds.attrs)
        if attrs:
            print(f"    - Attributes : {_attrs_str(attrs)}")

    # ── Temporal coverage ─────────────────────────────────────────────────────
    print(f"\n{'='*70}")
    print("TEMPORAL COVERAGE")
    print(f"{'='*70}")

    ts_ds = None
    for candidate in ("original_timestamps", "ts", "timestamps"):
        if candidate in f:
            ts_ds = f[candidate][:]
            print(f"\n  Timestamp dataset: '{candidate}'")
            break

    if ts_ds is not None:
        if ts_ds.dtype.kind in ("i", "u") and ts_ds.max() > 1e9 * 1000:
            # milliseconds since epoch
            dates = [_ts_to_date(int(t)) for t in ts_ds]
            print(f"  • Unit            : milliseconds since Unix epoch")
        else:
            # ordinal days (matplotlib / date ordinal)
            from datetime import date as date_cls
            try:
                dates = [date_cls.fromordinal(int(t)).isoformat() for t in ts_ds]
                print(f"  • Unit            : date ordinal")
            except Exception:
                dates = [str(t) for t in ts_ds]
        print(f"  • N timestamps    : {len(dates)}")
        print(f"  • Date range      : {min(dates)}  →  {max(dates)}")
    else:
        print("  (no recognised timestamp dataset found)")

    # ── Spectral / spatial summary ────────────────────────────────────────────
    print(f"\n{'='*70}")
    print("SPECTRAL & SPATIAL SUMMARY")
    print(f"{'='*70}")

    if spectral_name is not None:
        ds = f[spectral_name]
        n_ts, n_bands, n_pixels = ds.shape
        print(f"\n  Spectral dataset  : '{spectral_name}'")
        print(f"  • Timestamps      : {n_ts}")
        print(f"  • Bands           : {n_bands}")
        print(f"  • Pixels per date : {n_pixels:,}")
        print(f"  • Data type       : {ds.dtype}  (uint16 range 0 – 65534; 65535 = NoData)")
        print(f"  • NoData sentinel : {NODATA_VAL}")

        # Sample NoData fraction from the first and last timestamps
        for label, idx in [("first timestamp", 0), ("last timestamp", n_ts - 1)]:
            row = ds[idx, 0, :]          # band 0 only for speed
            nd_frac = np.sum(row == NODATA_VAL) / row.size * 100
            print(f"  • NoData % ({label}, band 0): {nd_frac:.1f}%")

        # Chunk layout interpretation
        if ds.chunks is not None:
            c_ts, c_b, c_px = ds.chunks
            print(f"  • Chunk layout    : {c_ts} timestamp(s) × {c_b} band(s) × {c_px} pixel(s)")
    else:
        print("  (no 3-D 10-band spectral dataset found)")

    # ── Per-timestamp metadata datasets ──────────────────────────────────────
    meta_candidates = [
        "cloud_cover_pt", "clear_pixel_count_pt", "count_orbit_pixels_pt",
        "S2_filename", "S2_original_filenames",
    ]
    found_meta = [n for n in meta_candidates if n in f]
    if found_meta:
        print(f"\n  Per-timestamp metadata datasets: {', '.join(found_meta)}")

print(f"\n{'='*70}")
print("END OF REPORT")
print(f"{'='*70}\n")
