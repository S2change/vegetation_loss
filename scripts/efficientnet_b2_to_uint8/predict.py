"""
predict.py — Batch inference for EfficientNet-B2 U-Net change detection.

Designed for HPC use where the model is loaded once and called repeatedly
on batches of before/after 256×256 chips.  This file is self-contained:
it does not import from dataset.py or model.py so it can be dropped into
the HPC pipeline as-is.

Public API
----------
load_model(weights_path, device=None)  → nn.Module (eval mode)

predict_before_after_chips(
    before_batch, after_batch, model_or_path, device=None
) → np.ndarray (B, H, W) uint8
     0=Background  1=Cuts  2=Fires  255=NoData

Typical HPC usage
-----------------
    from predict import load_model, predict_before_after_chips

    model = load_model("weights/best_model.pth")   # load once
    for before_batch, after_batch in data_stream:
        labels = predict_before_after_chips(before_batch, after_batch, model)

Note
----
Post-processing (per-class morphological closing + small-component removal)
is intentionally NOT applied here.  Apply it downstream via
postprocess.postprocess_prediction using configs.CLOSING_RADIUS_PARAMS and
configs.MIN_PATCH_SIZE.
"""

import sys
from pathlib import Path

_here = Path(__file__).resolve().parent
sys.path.insert(0, str(_here))

import numpy as np
import torch
import segmentation_models_pytorch as smp

import configs as C

# ── Preprocessing ─────────────────────────────────────────────────────────────

_MEAN = torch.tensor(C.NORM_MEAN).view(-1, 1, 1)   # (10, 1, 1)
_STD  = torch.tensor(C.NORM_STD).view(-1, 1, 1)    # (10, 1, 1)


def _to_uint8(arr_hwc):
    """(H, W, C) uint16 → uint8 via per-band q0.02–q0.98 stretch.

    NoData (NODATA_UINT16) maps to NODATA_UINT8 (255).
    Returns arr unchanged if already uint8.
    """
    if arr_hwc.dtype == np.uint8:
        return arr_hwc
    arr    = arr_hwc.astype(np.float32)
    nodata = arr == C.NODATA_UINT16
    arr[nodata] = np.nan
    out = np.empty(arr.shape, dtype=np.uint8)
    for b in range(arr.shape[2]):
        band, nd = arr[:, :, b], nodata[:, :, b]
        q02, q98 = np.nanpercentile(band, [2, 98])
        denom  = float(q98 - q02) if q98 > q02 else 1.0
        scaled = np.clip((band - q02) / denom * (C.NODATA_UINT8 - 1),
                         0, C.NODATA_UINT8 - 1)
        scaled[nd] = C.NODATA_UINT8
        out[:, :, b] = scaled.astype(np.uint8)
    return out


def _chip_to_tensor(arr_hwc):
    """(H, W, C) uint16 or uint8 chip → normalised (C, H, W) float32 tensor."""
    u8 = _to_uint8(arr_hwc)
    t  = torch.from_numpy(u8.transpose(2, 0, 1)).float() / 255.0
    return (t - _MEAN) / _STD


# ── Model ─────────────────────────────────────────────────────────────────────

def load_model(weights_path, device=None):
    """Load EfficientNet-B2 U-Net from a .pth checkpoint; return in eval mode.

    Parameters
    ----------
    weights_path : str or Path
    device       : torch.device or None — auto-detected when None

    Returns
    -------
    model : nn.Module, on `device`, in eval mode
    """
    if device is None:
        device = torch.device('cuda' if torch.cuda.is_available() else 'cpu')
    model = smp.Unet(
        encoder_name="efficientnet-b2",
        encoder_weights=None,
        in_channels=C.NUM_BANDS * 2,
        classes=C.NUM_CLASSES,
        activation=None,
    ).to(device)
    state = torch.load(weights_path, map_location=device, weights_only=False)
    model.load_state_dict(state)
    model.eval()
    return model


# ── Inference ─────────────────────────────────────────────────────────────────

def predict_before_after_chips(before_batch, after_batch, model_or_path,
                               device=None):
    """Segment a batch of before/after 256×256 chip pairs.

    Parameters
    ----------
    before_batch  : list of (H, W, C) arrays, uint8 or uint16
    after_batch   : list of (H, W, C) arrays, uint8 or uint16
    model_or_path : nn.Module loaded by load_model(), or str/Path to .pth file
    device        : torch.device or None (auto-detected)

    Returns
    -------
    labels : np.ndarray (B, H, W) uint8
             0=Background  1=Cuts  2=Fires  255=NoData
    """
    if device is None:
        device = torch.device('cuda' if torch.cuda.is_available() else 'cpu')

    if isinstance(model_or_path, (str, Path)):
        model = load_model(model_or_path, device)
    else:
        model = model_or_path

    # Nodata mask: True where either image has nodata in any band
    nodata_mask = np.stack([
        np.any(before_batch[i] == C.NODATA_UINT16, axis=-1) |
        np.any(after_batch[i]  == C.NODATA_UINT16, axis=-1)
        for i in range(len(before_batch))
    ])  # (B, H, W) bool

    t_before = torch.stack([_chip_to_tensor(before_batch[i])
                            for i in range(len(before_batch))]).to(device)
    t_after  = torch.stack([_chip_to_tensor(after_batch[i])
                            for i in range(len(after_batch))]).to(device)
    x = torch.cat([t_before, t_after], dim=1)   # (B, 20, H, W)

    with torch.no_grad():
        logits = model(x)                        # (B, NUM_CLASSES, H, W)
        probs  = torch.softmax(logits, dim=1)
        pred   = torch.argmax(probs, dim=1)      # (B, H, W)

        if C.CUTS_THRESHOLD is not None:
            cuts_id = next(
                (k for k, v in C.CLASS_NAMES.items() if v == 'Cuts'), None
            )
            if cuts_id is not None:
                pred[probs[:, cuts_id] > C.CUTS_THRESHOLD] = cuts_id

    labels = pred.cpu().numpy().astype(np.uint8)
    labels[nodata_mask] = C.NODATA_UINT8
    return labels
