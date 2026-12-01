"""
Search Sentinel-2 L2A scenes via the Copernicus Data Space Ecosystem (CDSE)
STAC API for multiple tiles and years.

Outputs one CSV per (year, tile) combination to OUT_DIR.
All SCL-class statistics are percentages of valid (non-NODATA) pixels in the
orbit swath.  'nodata' itself is the percentage of the full tile grid that
falls outside the orbit swath.
"""

import csv
import requests
from datetime import datetime, timezone
from pathlib import Path

# ── Configuration ──────────────────────────────────────────────────────────────
YEARS = [2025]
TILES = ['T29SMC', 'T29TQF', 'T29SMD', 'T29TQG', 'T29SNB', 'T29TME', 'T29SNC', 'T29SND', 'T29SPB', 'T29SPC', 'T29TNE', 'T29SPD', 'T29TNF', 'T29TNG', 'T29TPE', 'T29TPF', 'T29TPG']

OUT_DIR = Path(r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\S2_tiles_timestamps")
OUT_DIR.mkdir(parents=True, exist_ok=True)

# ── Helpers ────────────────────────────────────────────────────────────────────
STAC_URL = "https://stac.dataspace.copernicus.eu/v1/collections/sentinel-2-l2a/items"
LIMIT = 100

# SCL class percentages (denominator = valid pixels, i.e. non-NODATA orbit swath)
STATS_FIELDS = [
    "nodata",             # % of full tile grid outside the orbit swath
    "saturated_defective",
    "dark_area",
    "cloud_shadow",
    "vegetation",
    "not_vegetated",
    "water",
    "unclassified",
    "medium_proba_clouds",
    "high_proba_clouds",
    "thin_cirrus",
]

CSV_FIELDS = [
    "datetime", "sensing_ms",
    "relative_orbit", "absolute_orbit",
    "eo:cloud_cover", "eo:snow_cover",
] + STATS_FIELDS + ["id"]


def sensing_ms(dt_str: str) -> int:
    """Sensing timestamp in milliseconds from an ISO-8601 datetime string."""
    dt = datetime.fromisoformat(dt_str.replace("Z", "+00:00"))
    return int(dt.timestamp() * 1000)


def mgrs_code(tile: str) -> str:
    """Convert tile name 'T29SMC' → STAC grid:code 'MGRS-29SMC'."""
    return f"MGRS-{tile.lstrip('T')}"


def fetch_scenes(tile: str, year: int) -> list:
    """Fetch all S2 L2A STAC items for one tile and year, following pagination."""
    cql2 = (
        f"grid:code = '{mgrs_code(tile)}'"
        f" AND datetime >= '{year}-01-01T00:00:00Z'"
        f" AND datetime <= '{year}-12-31T23:59:59Z'"
    )
    url = STAC_URL
    params = {"filter": cql2, "filter-lang": "cql2-text", "limit": LIMIT}
    results, page = [], 1
    while True:
        resp = requests.get(url, params=params)
        resp.raise_for_status()
        body = resp.json()
        items = body.get("features", [])
        results.extend(items)
        print(f"    page {page}: {len(items)} scenes  (total: {len(results)})")
        next_href = next(
            (lnk["href"] for lnk in body.get("links", []) if lnk["rel"] == "next"),
            None,
        )
        if not next_href:
            break
        url, params, page = next_href, {}, page + 1
    return results


def write_csv(scenes: list, path: Path) -> None:
    with open(path, "w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=CSV_FIELDS)
        writer.writeheader()
        for item in scenes:
            props = item.get("properties", {})
            stats = props.get("statistics", {})
            dt = props.get("datetime", "")
            row = {
                "datetime":       dt,
                "sensing_ms":     sensing_ms(dt) if dt else "",
                "relative_orbit": props.get("sat:relative_orbit", ""),
                "absolute_orbit": props.get("sat:absolute_orbit", ""),
                "eo:cloud_cover": props.get("eo:cloud_cover", ""),
                "eo:snow_cover":  props.get("eo:snow_cover", ""),
                "id":             item.get("id", ""),
            }
            for field in STATS_FIELDS:
                row[field] = stats.get(field, "")
            writer.writerow(row)


# ── Main loop ──────────────────────────────────────────────────────────────────
for year in YEARS:
    for tile in TILES:
        print(f"\n{tile}  {year}")
        scenes = fetch_scenes(tile, year)

        seen, unique = set(), []
        for item in scenes:
            key = item.get("id")
            if key not in seen:
                seen.add(key)
                unique.append(item)
        if len(unique) < len(scenes):
            print(f"  ({len(scenes) - len(unique)} duplicate(s) removed)")

        out_path = OUT_DIR / f"stac_{year}_{tile}.csv"
        write_csv(unique, out_path)
        print(f"  {len(unique)} scenes → {out_path}")
