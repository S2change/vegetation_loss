"""
display_hdf5_ts_cloud_clean_orbit_pixls.py

Reads a per-tile HDF5 file (CNCA format) and prints a chronological table of
all timestamps with the following columns:

  Date         — calendar date derived from the 'ts' (ordinal) dataset
  Cloud%       — cloud cover percentage ('cloud_cover_pt')
  days         — days since the previous acquisition
  clear_pixls  — number of clear pixels ('clear_pixel_count_pt')
  orbit_pixls  — number of orbit pixels ('count_orbit_pixels_pt')
  S2 prefix    — first 10 characters of the chip filename ('S2_filename')
  S2 orig      — original Sentinel-2 product name ('S2_original_filenames')

Also reports:
  - total number of timestamps
  - number of distinct calendar dates
  - duplicated dates (same ordinal, different acquisitions), with filenames
  - duplicated exact timestamps (millisecond-level)

Configure TILE and HDF5_PATH at the top of the script before running.

Usage:
    python display_hdf5_ts_cloud_clean_orbit_pixls.py
"""
import os
import h5py
import numpy as np
import matplotlib.pyplot as plt
from datetime import date

TILE='T29SMD'
HDF5_PATH = os.path.join(r"H:\outputs_ROI\hdf5", TILE, "hdf5", TILE+".h5")
# HDF5_PATH = r"/users1/dgt/hdf5/T29SMD.h5"
#HDF5_FOLDER = r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\testes_cnca_filtar_hdf5_nuvems\exemplos_geotiff_CNCA\hdf5"
#HDF5_PATH = os.path.join(HDF5_FOLDER, TILE+".h5")

MAX_NUMBER_OF_DATES = 30 # indicative; not always enforced
MAX_THETA=10 # maximum number of days for single linkage of dates
MAX_CLUSTER_AMPLITUDE=20 # cluster should not span more than 15 days
MIN_DATE="2023-01-31"
MAX_DATE= "2025-02-31"

_TABLE_HEADER = (
    f"{'Date':<12}  {'Cloud%':>6}  {'days':>5}  {'clear_pixls':>10} "
    f"{'orbit_pixls':>10} {'S2 prefix':>15} {'S2 orig':<20}"
)
_TABLE_SEP = "-" * 95


def _print_table_row(pos, i, dates_list, cloud_cover,
                     clear_pixel_count_pt, count_orbit_pixels_pt,
                     filenames, S2_original_filenames, removed=None):
    gap = '-' if pos == 0 else str((dates_list[pos] - dates_list[pos - 1]).days)
    removed_str = f"  (-{removed[0]},-{removed[1]})" if removed is not None else ""
    print(
        f"{dates_list[pos].isoformat():<12}  {cloud_cover[i]:>5}%  {gap:>5} "
        f"{clear_pixel_count_pt[i]:>10} {count_orbit_pixels_pt[i]:>10}  "
        f"{filenames[i][:10]:>15}  {S2_original_filenames[i]}{removed_str}"
    )


def select_dates(ordinals, clear_pixel_count_pt, cloud_cover,
                 count_orbit_pixels_pt, filenames, S2_original_filenames):
    """
    Iteratively thin the date series using single-link clustering.

    If MIN_DATE / MAX_DATE are set, thinning is restricted to dates within
    [MIN_DATE, MAX_DATE]; dates outside that window are always preserved.
    MAX_NUMBER_OF_DATES applies to the thinned inside-window dates only.

    For theta = 1, 2, 3, ...:
      1. Group the current surviving inside-window dates into single-link
         clusters: two consecutive dates (sorted) belong to the same cluster
         when their gap is ≤ theta days.
      2. Within each cluster keep the date with the highest
         clear_pixel_count_pt; discard the rest.
      3. Stop when the number of surviving inside-window dates
         ≤ MAX_NUMBER_OF_DATES.

    The result is a temporally well-distributed subset that favours the
    clearest acquisitions.

    Returns
    -------
    sel : list of int
        Indices (into the original arrays) of the selected dates, sorted
        chronologically.
    """
    all_sorted = list(np.argsort(ordinals))

    # Partition into inside-window (to thin) and outside (always kept)
    min_ord = date.fromisoformat(MIN_DATE).toordinal() if MIN_DATE else None
    max_ord = date.fromisoformat(MAX_DATE).toordinal() if MAX_DATE else None

    def _in_window(i):
        o = int(ordinals[i])
        if min_ord is not None and o < min_ord:
            return False
        if max_ord is not None and o > max_ord:
            return False
        return True

    outside = [i for i in all_sorted if not _in_window(i)]
    sel     = [i for i in all_sorted if     _in_window(i)]

    # before[i], after[i] = dates removed before / after i across all iterations
    before        = {i: 0 for i in sel}
    after         = {i: 0 for i in sel}
    # earliest/latest ordinal of the original dates each survivor represents
    earliest      = {i: int(ordinals[i]) for i in sel}
    latest        = {i: int(ordinals[i]) for i in sel}
    # full sorted list of original ordinals each survivor represents
    cluster_dates = {i: [int(ordinals[i])] for i in sel}

    for theta in range(1, MAX_THETA+1):
        ords = np.array([ordinals[i] for i in sel])

        # Single-link clustering: merge consecutive dates ≤ theta days apart,
        # subject to the cluster not spanning more than MAX_CLUSTER_AMPLITUDE days
        clusters, current = [], [sel[0]]
        for j in range(1, len(sel)):
            span_if_merged = latest[sel[j]] - earliest[current[0]]
            amplitude_ok   = (MAX_CLUSTER_AMPLITUDE is None or
                              span_if_merged <= MAX_CLUSTER_AMPLITUDE)
            if ords[j] - ords[j - 1] <= theta and amplitude_ok:
                current.append(sel[j])
            else:
                clusters.append(current)
                current = [sel[j]]
        clusters.append(current)

        # Keep the date with the most clear pixels; accumulate before/after counts
        # and track the span of original dates each survivor represents
        new_sel = []
        for cl in clusters:
            best = max(cl, key=lambda i: clear_pixel_count_pt[i])
            for j in cl:
                if j == best:
                    continue
                total_j = before[j] + 1 + after[j]
                if ordinals[j] < ordinals[best]:
                    before[best] += total_j
                else:
                    after[best] += total_j
            earliest[best]      = min(earliest[j] for j in cl)
            latest[best]        = max(latest[j]   for j in cl)
            cluster_dates[best] = sorted(sum([cluster_dates[j] for j in cl], []))
            new_sel.append(best)
        sel = sorted(new_sel, key=lambda i: ordinals[i])

        if len(sel) <= MAX_NUMBER_OF_DATES:
            break

    # removed_map[i] = (n_before, n_after) dates discarded in favour of i
    removed_map = {i: (before[i], after[i]) for i in sel}
    for i in outside:
        removed_map[i] = (0, 0)

    # Merge thinned inside dates with always-preserved outside dates
    combined = sorted(sel + outside, key=lambda i: ordinals[i])

    dates_sel = [date.fromordinal(int(ordinals[i])) for i in combined]
    print(f"\nselect_dates: {len(sel)} inside-window dates selected"
          f" (theta = {theta} days) + {len(outside)} preserved outside"
          f" → {len(combined)} total\n")
    print(_TABLE_HEADER + "   removed")
    print(_TABLE_SEP)
    for pos, i in enumerate(combined):
        _print_table_row(pos, i, dates_sel, cloud_cover,
                         clear_pixel_count_pt, count_orbit_pixels_pt,
                         filenames, S2_original_filenames,
                         removed=removed_map[i])

    # Table: one row per cluster; mid-date and gap refer to the boundary with
    # the *previous* cluster (using latest/earliest original dates, not representatives)
    sel_sorted = sorted(sel, key=lambda i: ordinals[i])
    mid_dates  = [
        date.fromordinal((latest[sel_sorted[k]] + earliest[sel_sorted[k + 1]]) // 2)
        for k in range(len(sel_sorted) - 1)
    ]
    print(f"\n{'Mid-date':<12}  {'Gap':>5}  {'Size':>4}  Dates in cluster")
    print("-" * 80)
    for k, i in enumerate(sel_sorted):
        if k == 0:
            mid_str = "-"
            gap_str = "-"
        else:
            mid_str = mid_dates[k - 1].isoformat()
            gap_str = str(earliest[i] - latest[sel_sorted[k - 1]])
        size      = len(cluster_dates[i])
        dates_str = ", ".join(date.fromordinal(o).isoformat() for o in cluster_dates[i])
        print(f"{mid_str:<12}  {gap_str:>5}  {size:>4}  {dates_str}")

    total_in_window = sum(len(cluster_dates[i]) for i in sel_sorted)
    n_clusters      = len(sel_sorted)
    print(f"\nTotal original dates in window: {total_in_window}  |  Clusters: {n_clusters}")

    return combined, mid_dates


def main():
    with h5py.File(HDF5_PATH, 'r') as h5f:
        ordinals       = h5f["ts"][:]               # date ordinals, shape (n_times,)
        timestamps_ms  = h5f["original_timestamps"][:]
        cloud_cover    = h5f["cloud_cover_pt"][:]   # uint8, 0-100
        count_orbit_pixels_pt    = h5f["count_orbit_pixels_pt"][:]   # uint64 
        clear_pixel_count_pt    = h5f["clear_pixel_count_pt"][:]   # uint64
        filenames      = [s.decode('ascii') for s in h5f["S2_filename"][:]]
        S2_original_filenames = [s.decode('ascii') for s in h5f["S2_original_filenames"][:]]

    dates = [date.fromordinal(int(o)) for o in ordinals]
    n = len(dates)
    print(f"Total timestamps : {n}")

    # Duplicate check on ordinal (same calendar date)
    unique_ordinals, counts = np.unique(ordinals, return_counts=True)
    duplicated = unique_ordinals[counts > 1]
    print(f"Distinct dates   : {len(unique_ordinals)}")
    if duplicated.size > 0:
        print(f"Duplicated dates ({len(duplicated)}):")
        for o in duplicated:
            idx = np.where(ordinals == o)[0]
            print(f"  {date.fromordinal(int(o))} — indices {idx.tolist()}")
            for i in idx:
                print(f"    {filenames[i]}  cloud={cloud_cover[i]}%")
    else:
        print("No duplicated dates.")

    # Duplicate check on exact timestamp_ms
    unique_ts, counts_ts = np.unique(timestamps_ms, return_counts=True)
    dup_ts = unique_ts[counts_ts > 1]
    print(f"Distinct exact timestamps: {len(unique_ts)}")
    if dup_ts.size > 0:
        print(f"Duplicated exact timestamps: {len(dup_ts)}")

    # Print all timestamps ordered by date
    order = list(np.argsort(ordinals))
    print(f"\n{_TABLE_HEADER}")
    print(_TABLE_SEP)
    for pos, i in enumerate(order):
        _print_table_row(pos, i, dates, cloud_cover,
                         clear_pixel_count_pt, count_orbit_pixels_pt,
                         filenames, S2_original_filenames)

    # Sparse temporally-distributed subset + mid-dates
    selected, mid_dates = select_dates(ordinals, clear_pixel_count_pt, cloud_cover,
                                       count_orbit_pixels_pt, filenames, S2_original_filenames)


if __name__ == "__main__":
    main()
