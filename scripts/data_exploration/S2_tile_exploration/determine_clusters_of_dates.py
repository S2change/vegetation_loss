"""
determine_clusters_of_dates.py

Groups Sentinel-2 acquisition dates from an HDF5 file into temporal clusters
and returns the cluster boundaries (mid-dates) together with the cluster
members and their median dates.

Public API
----------
determine_clusters_of_dates(path_to_hdf5, ts_start_ordinal, ts_end_ordinal)
    -> (list_of_potential_change_dates_ordinal,
        list_of_date_clusters_ordinal,
        list_of_median_dates_ordinal)

Clustering rules
----------------
For theta = 1, 2, ..., MAX_THETA:
  1. Group surviving dates into single-link clusters: consecutive dates
     (sorted) are merged when their gap ≤ theta days AND the resulting
     cluster span ≤ MAX_CLUSTER_AMPLITUDE days.
  2. Within each cluster keep the date with the highest
     clear_pixel_count_pt; discard the rest.
  3. Stop when the number of surviving dates ≤ MAX_NUMBER_OF_DATES.

Usage (standalone test):
    python determine_clusters_of_dates.py
"""

import h5py
import numpy as np
from datetime import date as _date

# ── Clustering parameters ─────────────────────────────────────────────────────
MAX_THETA             = 3   # maximum gap (days) for single-link merging
MAX_CLUSTER_AMPLITUDE = 5   # a cluster must not span more than this many days


def determine_clusters_of_dates(path_to_hdf5, ts_start_ordinal, ts_end_ordinal):
    """
    Read acquisition dates from an HDF5 file, filter to the requested window,
    and group them into temporal clusters by iterative single-link clustering.

    Parameters
    ----------
    path_to_hdf5     : str or Path
    ts_start_ordinal : int or None — inclusive lower bound (date.toordinal())
    ts_end_ordinal   : int or None — inclusive upper bound

    Returns
    -------
    list_of_potential_change_dates_ordinal : list of int, length N-1
        Mid-date (ordinal) between the latest date of cluster k and the
        earliest date of cluster k+1 — natural candidate dates for change
        detection.
    list_of_date_clusters_ordinal : list of list of int, length N
        Each sub-list holds the ordinal dates of all acquisitions in that
        cluster, sorted chronologically.
    list_of_median_dates_ordinal : list of int, length N
        Median ordinal date of each cluster.
    """
    with h5py.File(path_to_hdf5, "r") as f:
        ordinals = np.asarray(f["ts"]).astype(int)

    # Filter to window and sort
    mask = np.ones(len(ordinals), dtype=bool)
    if ts_start_ordinal is not None:
        mask &= ordinals >= ts_start_ordinal
    if ts_end_ordinal is not None:
        mask &= ordinals <= ts_end_ordinal

    window_ordinals = sorted(int(o) for o in ordinals[mask])

    # Start: each date is its own cluster
    clusters = [[o] for o in window_ordinals]

    for theta in range(1, MAX_THETA + 1):
        merged, current = [], clusters[0]
        for j in range(1, len(clusters)):
            gap            = clusters[j][0] - current[-1]
            span_if_merged = clusters[j][-1] - current[0]
            amplitude_ok   = (MAX_CLUSTER_AMPLITUDE is None or
                              span_if_merged <= MAX_CLUSTER_AMPLITUDE)
            if gap <= theta and amplitude_ok:
                current = current + clusters[j]
            else:
                merged.append(current)
                current = clusters[j]
        merged.append(current)
        clusters = merged

    list_of_date_clusters_ordinal = clusters
    list_of_median_dates_ordinal  = [int(np.median(cl)) for cl in clusters]
    list_of_potential_change_dates_ordinal = [
        (clusters[k][-1] + clusters[k + 1][0]) // 2
        for k in range(len(clusters) - 1)
    ]

    return (list_of_potential_change_dates_ordinal,
            list_of_date_clusters_ordinal,
            list_of_median_dates_ordinal)


def plot_clusters(clusters, change_dates, medians, tile="",
                  save_path=None, show=True):
    """Plot acquisition timestamps and their cluster assignments on a timeline.

    Parameters
    ----------
    clusters      : list of list of int  (date ordinals per cluster)
    change_dates  : list of int          (mid-ordinal between consecutive clusters)
    medians       : list of int          (median ordinal per cluster)
    tile          : str                  (used in the title)
    save_path     : str or None          (PNG/PDF path; None → no file saved)
    show          : bool                 (call plt.show())
    """
    import matplotlib.pyplot as plt
    import matplotlib.dates as mdates
    import matplotlib.lines as mlines
    import matplotlib.patches as mpatches
    from datetime import date

    n_clusters = len(clusters)
    cmap       = plt.colormaps.get_cmap("tab20")
    colors     = [cmap(k) for k in range(n_clusters)]

    # ── Layout geometry (data y-coordinates) ──────────────────────────────────
    Y_LINE = 1.0    # horizontal baseline
    Y_LO   = 0.75   # bottom of timestamp tick marks
    Y_HI   = 1.25   # top  of timestamp tick marks
    LPI = 10   # ~3 labels per inch

    # ── Figure ────────────────────────────────────────────────────────────────
    total_days = max(
        (date.fromordinal(clusters[-1][-1]) -
         date.fromordinal(clusters[0][0])).days, 1
    )
    fig_w = max(12, total_days / 30)   # ~1 inch per month
    fig, ax = plt.subplots(figsize=(fig_w, 3.2))

    # Draw baseline
    ax.axhline(Y_LINE, color="black", linewidth=0.7, zorder=1)

    for k, (cluster, color) in enumerate(zip(clusters, colors)):
        dates_cl  = [date.fromordinal(o) for o in cluster]
        med_date  = date.fromordinal(medians[k])

        # Coloured background band spanning the cluster
        ax.axvspan(dates_cl[0], dates_cl[-1],
                   ymin=0.20, ymax=0.58,   # axes fraction for span bars
                   alpha=0.35, color=color, zorder=2)

        # Tick mark for every acquisition in the cluster
        for d in dates_cl:
            ax.vlines(d, Y_LO, Y_HI, colors=color,
                      linewidth=1.6, alpha=0.85, zorder=3)

        # Diamond at the median date
        ax.plot(med_date, Y_LINE, marker="D", color=color,
                markersize=6, markeredgecolor="black",
                markeredgewidth=0.5, zorder=5)

        # Cluster label centred below the span band
        mid_ord  = int(np.median(cluster))
        mid_date = date.fromordinal(mid_ord)
        ax.text(mid_date, 0.02, f"C{k + 1}",
                transform=ax.get_xaxis_transform(),
                ha="center", va="bottom",
                fontsize=7, color=color, fontweight="bold")

    # Potential change dates — vertical dashed gray lines
    for cd in change_dates:
        ax.axvline(date.fromordinal(cd),
                   color="dimgray", linewidth=0.9,
                   linestyle="--", alpha=0.65, zorder=4)

    # ── Axes formatting ───────────────────────────────────────────────────────
    ax.set_ylim(0.5, 1.6)
    ax.set_yticks([])
    for spine in ("left", "right", "top"):
        ax.spines[spine].set_visible(False)

    interval = max(1, int(total_days // (fig_w * LPI)))   # ~3 labels per inch
    ax.xaxis.set_major_locator(mdates.MonthLocator(interval=interval))
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%b %Y"))
    plt.setp(ax.get_xticklabels(), rotation=35, ha="right", fontsize=8)

    title = f"Temporal clustering of Sentinel-2 acquisitions: max link={MAX_THETA} days; max_span={MAX_CLUSTER_AMPLITUDE} days"
    if tile:
        title += f"  —  tile {tile}"
    ax.set_title(title, fontsize=10, pad=8)

    # ── Legend ────────────────────────────────────────────────────────────────
    legend_handles = [
        mlines.Line2D([], [], color="gray", lw=1.6, alpha=0.8,
                      label="Acquisition date"),
        mpatches.Patch(color="gray", alpha=0.35,
                       label="Cluster span"),
        mlines.Line2D([], [], color="gray", marker="D", markersize=6,
                      markeredgecolor="black", markeredgewidth=0.5,
                      lw=0, label="Cluster median"),
        mlines.Line2D([], [], color="dimgray", lw=0.9, ls="--", alpha=0.65,
                      label="Potential change date"),
    ]
    ax.legend(handles=legend_handles, loc="upper left",
              fontsize=7.5, framealpha=0.85, ncol=2)

    plt.tight_layout()

    if save_path:
        plt.savefig(save_path, dpi=150, bbox_inches="tight")
        print(f"Plot saved: {save_path}")
    if show:
        plt.show()
    return fig, ax


if __name__ == "__main__":
    import os

    TILE       = "T29SMD"
    HDF5_PATH  = os.path.join(r"H:\outputs_ROI\hdf5", TILE, "hdf5", TILE + ".h5")
    START_DATE = "2023-07-01"
    END_DATE   = "2023-09-01"

    # Set to True to display the cluster timeline plot
    PLOT_CLUSTERS  = True
    # Optional: set a path to save the figure (e.g. r"C:\...\clusters_T29SMD.png")
    PLOT_SAVE_PATH = r"C:\Users\mlc\OneDrive - Universidade de Lisboa\Documents\investigacao-projectos-reviews-alunos-juris\projetos\DGT-S2CHANGE_2023\plots\determine_cluster_of_dates.png"

    ts_start = _date.fromisoformat(START_DATE).toordinal() if START_DATE else None
    ts_end   = _date.fromisoformat(END_DATE).toordinal()   if END_DATE   else None

    change_dates, clusters, medians = determine_clusters_of_dates(
        HDF5_PATH, ts_start, ts_end
    )

    print(f"N clusters : {len(clusters)}")
    print(f"N mid-dates: {len(change_dates)}\n")
    for k, cl in enumerate(clusters):
        mid_str = _date.fromordinal(change_dates[k - 1]).isoformat() if k > 0 else "-"
        med_str = _date.fromordinal(medians[k]).isoformat()
        cl_str  = ", ".join(_date.fromordinal(o).isoformat() for o in cl)
        print(f"  mid={mid_str}  cluster {k+1:>2} (size {len(cl):>2}, median {med_str}): {cl_str}")

    if PLOT_CLUSTERS:
        plot_clusters(clusters, change_dates, medians,
                      tile=TILE, save_path=PLOT_SAVE_PATH, show=True)
