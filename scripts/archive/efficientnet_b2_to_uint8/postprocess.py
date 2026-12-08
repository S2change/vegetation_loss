"""
postprocess.py — shared post-processing used by both test.py (inference)
and train.py (validation F1 computation).
"""

import numpy as np
from scipy.ndimage import binary_closing, label as nd_label


def postprocess_prediction(pred, min_size, radius_params, radius_default):
    """
    1. Morphological closing per class with a class-specific radius drawn from
       radius_params (dict {class_id: radius}); falls back to radius_default.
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
        for i in range(1, n + 1):
            if (labeled == i).sum() < min_size:
                out[labeled == i] = 0

    return out
