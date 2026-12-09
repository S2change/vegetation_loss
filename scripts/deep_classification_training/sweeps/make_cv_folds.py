"""
make_cv_folds.py — writes cv_folds.json: the K-fold split of the pooled
training_data + validation_data chips used for cross-validation
(CV_FOLD in configs.py, sweeps/make_cv_grid.py). testing_data is not used and
stays the independent hold-out set.

Spatial grouping: every vchip (4 × 4 km) is cut into 4 overlapping 256 × 256
chips (vchip_[out_]<x>_<y>_<date>_<01-04>), the same location can have several
dates, and vchips less than 4 km apart overlap on the ground. Chips of vchips
whose coordinates are less than VCHIP_SIZE_M apart in both x and y are linked,
and each connected group goes as a whole into one fold, so no fold is
validated on pixels it was trained on.

Stratification: groups are assigned greedily, largest first, each to the fold
where it least increases the sum of the squared relative loads (chips, Cuts
pixels, Fires pixels, chips with Cuts, chips with Fires; fold size weighted
twice), i.e. where the classes it carries are least represented so far. The
assignment is deterministic.

Run it where the chips are (EFFB2_WORKDIR, e.g. on a Deucalion login node), then
copy cv_folds.json into sweeps/ of the code folder and commit it:
    python sweeps/make_cv_folds.py
    python sweeps/make_cv_folds.py --k 5
"""

import argparse
import hashlib
import json
import os
import re
import sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path

import numpy as np
from PIL import Image

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import configs as C   # noqa: E402

POOL_SPLITS = ("training_data", "validation_data")
VCHIP_SIZE_M = 4000
NAME_RE = re.compile(r"vchip_(?:out_)?(\d+)_(\d+)_(\d{8})_(\d+)$")
METRICS = ("chips", "cuts_px", "fires_px", "chips_with_cuts", "chips_with_fires")
WEIGHTS = {"chips": 2.0}   # fold size counts twice as much as each class metric


def chip_table(splits):
    """One record per chip: split, stem, vchip coordinates and labelled pixels per class."""
    remap = np.array(C.CLASS_REMAP, dtype=np.uint8)
    cuts = next(k for k, v in C.CLASS_NAMES.items() if v == "Cuts")
    fires = next(k for k, v in C.CLASS_NAMES.items() if v == "Fires")
    chips = []
    for split in splits:
        label_dir = Path(C.working_dir, split, "label")
        for path in sorted(label_dir.iterdir()):
            if path.suffix.lower() not in (".png", ".tif", ".tiff"):
                continue
            m = NAME_RE.match(path.stem)
            if not m:
                raise ValueError(f"Unexpected chip name: {path.name}")
            lb = np.array(Image.open(path), dtype=np.uint8)
            valid = lb != C.NODATA_UINT8
            cls = remap[np.clip(lb, 0, len(remap) - 1)][valid]
            chips.append({"split": split, "stem": path.stem,
                          "x": int(m.group(1)), "y": int(m.group(2)),
                          "cuts_px": int((cls == cuts).sum()),
                          "fires_px": int((cls == fires).sum())})
    return chips


def spatial_groups(chips, size):
    """Group id per chip: connected components of 'vchip coordinates closer than
    `size` in both x and y'."""
    locs = sorted({(c["x"], c["y"]) for c in chips})
    parent = list(range(len(locs)))

    def find(i):
        while parent[i] != i:
            parent[i] = parent[parent[i]]
            i = parent[i]
        return i

    for i, (xi, yi) in enumerate(locs):
        for j in range(i + 1, len(locs)):
            xj, yj = locs[j]
            if abs(xi - xj) < size and abs(yi - yj) < size:
                parent[find(i)] = find(j)
    root = {loc: find(i) for i, loc in enumerate(locs)}
    # number the groups in order of their first location, for readable ids
    ids = {}
    for loc in locs:
        ids.setdefault(root[loc], len(ids))
    return {c["stem"]: ids[root[(c["x"], c["y"])]] for c in chips}


def assign_folds(chips, groups, k):
    """Greedy balanced assignment of whole groups to k folds."""
    load = defaultdict(lambda: dict.fromkeys(METRICS, 0))
    for c in chips:
        g = load[groups[c["stem"]]]
        g["chips"] += 1
        g["cuts_px"] += c["cuts_px"]
        g["fires_px"] += c["fires_px"]
        g["chips_with_cuts"] += c["cuts_px"] > 0
        g["chips_with_fires"] += c["fires_px"] > 0
    total = {m: max(1, sum(g[m] for g in load.values())) for m in METRICS}
    folds = [dict.fromkeys(METRICS, 0) for _ in range(k)]
    fold_of_group = {}
    # largest groups first (by relative size over all metrics); ties by id
    order = sorted(load, key=lambda gid: (-sum(load[gid][m] / total[m] for m in METRICS), gid))
    for gid in order:
        g = load[gid]
        # increase of the sum over metrics of the squared relative fold loads:
        # a group goes where the classes it carries are least represented so far
        cost = [(sum(WEIGHTS.get(m, 1.0) * f[m] * g[m] / total[m] ** 2 for m in METRICS),
                 f["chips"], i)
                for i, f in enumerate(folds)]
        best = min(cost)[2]
        fold_of_group[gid] = best
        for m in METRICS:
            folds[best][m] += g[m]
    return fold_of_group, folds, total


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--k", type=int, default=5)
    ap.add_argument("--out", default=str(Path(__file__).with_name("cv_folds.json")))
    args = ap.parse_args()

    chips = chip_table(POOL_SPLITS)
    groups = spatial_groups(chips, VCHIP_SIZE_M)
    fold_of_group, folds, total = assign_folds(chips, groups, args.k)

    # testing_data chips whose vchip overlaps a pooled vchip (reported, not changed)
    test = chip_table(("testing_data",))
    pool_locs = {(c["x"], c["y"]) for c in chips}
    test_overlap = sum(any(abs(t["x"] - x) < VCHIP_SIZE_M and abs(t["y"] - y) < VCHIP_SIZE_M
                           for x, y in pool_locs) for t in test)

    out = {
        "created": datetime.now().isoformat(timespec="seconds"),
        "k": args.k,
        "pool_splits": list(POOL_SPLITS),
        "grouping": f"vchips with |dx| < {VCHIP_SIZE_M} m and |dy| < {VCHIP_SIZE_M} m "
                    f"linked; connected groups kept in one fold",
        "n_chips": len(chips),
        "n_groups": len(fold_of_group),
        "testing_chips_overlapping_pool": test_overlap,
        "fold_stats": [{**f, **{f"{m}_share": round(f[m] / total[m], 3) for m in METRICS}}
                       for f in folds],
        "folds": {c["stem"]: fold_of_group[groups[c["stem"]]] for c in chips},
        "groups": {c["stem"]: groups[c["stem"]] for c in chips},
    }
    text = json.dumps(out, indent=1)
    Path(args.out).write_text(text + "\n", newline="\n")

    print(f"{len(chips)} chips in {len(fold_of_group)} spatial groups -> {args.k} folds")
    print(f"{'fold':>4} " + " ".join(f"{m:>17}" for m in METRICS))
    for i, f in enumerate(folds):
        print(f"{i:>4} " + " ".join(f"{f[m]:>9} ({f[m] / total[m]:.2f})" for m in METRICS))
    print(f"testing_data chips overlapping a pooled vchip: {test_overlap} of {len(test)}")
    print(f"Wrote {args.out}  (sha256 {hashlib.sha256(text.encode()).hexdigest()[:12]})")


if __name__ == "__main__":
    main()
