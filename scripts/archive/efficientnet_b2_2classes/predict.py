"""
predict.py

Inference with the trained EfficientNet-B2 U-Net.

Public API:
    predict_chips(before_batch, after_batch, model_or_path, device=None)
        before_batch / after_batch : list of (H, W, C) uint16 numpy arrays
        model_or_path              : loaded model or path to a .pth checkpoint
        Returns                    : np.uint8 array (B, H, W)
                                     values 0-2 (class indices), 255 = nodata chip
"""

import os
import numpy as np
import torch
import torch.nn.functional as F
from scipy.ndimage import label as nd_label
from skimage.morphology import binary_closing, disk

import configs as C
from model import build_model
from dataset import chip_to_tensor


def postprocess(pred_hw, min_size=None, closing_radius=None):
    """Morphological closing + small-component removal on a (H, W) uint8 map."""
    min_size       = min_size       or C.MIN_PATCH_SIZE
    closing_radius = closing_radius or C.CLOSING_RADIUS
    result = pred_hw.copy()
    selem  = disk(closing_radius)
    for cls in range(1, C.NUM_CLASSES):
        mask       = result == cls
        mask       = binary_closing(mask, selem)
        lbl, n     = nd_label(mask)
        for comp in range(1, n + 1):
            if (lbl == comp).sum() < min_size:
                mask[lbl == comp] = False
        result[result == cls] = 0
        result[mask]          = cls
    return result


def predict_chips(before_batch, after_batch, model_or_path, device=None):
    if device is None:
        device = torch.device("cuda" if torch.cuda.is_available() else "cpu")

    if isinstance(model_or_path, (str, bytes, os.PathLike)):
        model = build_model(encoder_weights=None).to(device)
        model.load_state_dict(torch.load(model_or_path, map_location=device))
    else:
        model = model_or_path.to(device)
    model.eval()

    t_before = torch.stack([chip_to_tensor(img) for img in before_batch]).to(device)
    t_after  = torch.stack([chip_to_tensor(img) for img in after_batch]).to(device)
    x = torch.cat([t_before, t_after], dim=1)    # (B, 20, H, W)

    with torch.no_grad():
        logits = model(x)                         # (B, NUM_CLASSES, H, W)
        probs  = F.softmax(logits, dim=1)
        preds  = logits.argmax(dim=1)             # (B, H, W)
        if C.CUTS_THRESHOLD is not None:
            preds = torch.where(
                probs[:, 1] > C.CUTS_THRESHOLD,
                torch.ones_like(preds),
                preds,
            )

    results = preds.cpu().numpy().astype(np.uint8)
    results = np.stack([postprocess(results[i]) for i in range(len(results))])
    return results
