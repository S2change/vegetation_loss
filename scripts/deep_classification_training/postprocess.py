"""
postprocess.py — shared class decision and post-processing used by train.py
(validation F1), test.py and predict.py (inference) and sweep_postprocess.py.
"""

import numpy as np
from scipy.ndimage import binary_closing, label as nd_label


def probs_to_classes(probs, class_names, cuts_threshold=None, fires_threshold=None):
    """Class per pixel from softmax probabilities (B, C, H, W).

    The most probable class, except that Cuts with P(Cuts) ≤ cuts_threshold
    and Fires with P(Fires) ≤ fires_threshold revert to Background (0).
    Works on torch tensors and numpy arrays; returns (B, H, W) of the same kind.
    """
    pred = probs.argmax(1)
    for name, threshold in (('Cuts', cuts_threshold), ('Fires', fires_threshold)):
        cid = next((k for k, v in class_names.items() if v == name), None)
        if threshold is not None and cid is not None:
            pred[(pred == cid) & (probs[:, cid] <= threshold)] = 0
    return pred


def postprocess_prediction(pred, min_size, radius_params, radius_default):
    """
    1. Morphological closing per class with a class-specific radius drawn from
       radius_params (dict {class_id: radius}); falls back to radius_default.
       Radius 0 leaves the class unchanged.
    2. Removes connected components smaller than min_size (sets them to 0).
    Pixels with value 255 are treated as nodata and excluded throughout.
    """
    out   = pred.copy()
    valid = pred < 255

    # --- pass 1: closing (per-class radius) ---
    for cls in [c for c in np.unique(pred[valid]) if c != 0]:
        r      = radius_params.get(cls, radius_default)
        gy, gx = np.ogrid[-r:r+1, -r:r+1]
        disk   = (gx**2 + gy**2) <= r**2
        closed = binary_closing(pred == cls, structure=disk)
        out[closed & (out == 0) & valid] = cls   # fill only background pixels

    # --- pass 2: remove small components ---
    for cls in [c for c in np.unique(out[valid]) if c != 0]:
        labeled, n = nd_label(out == cls)
        if n:
            small = np.bincount(labeled.ravel()) < min_size   # size of each component
            small[0] = False                                  # 0 = not this class
            out[small[labeled]] = 0

    return out
