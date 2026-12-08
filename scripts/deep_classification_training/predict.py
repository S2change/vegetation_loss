"""
predict.py — Batch inference for the U-Net change-detection models.

Designed for HPC use where the model is loaded once and called repeatedly
on batches of before/after 256×256 chips.  This file is self-contained:
it does not import from dataset.py or model.py so it can be dropped into
the HPC pipeline together with configs.py and postprocess.py.

Input chips are expected as (H, W, C) uint16 arrays.  NODATA_UINT16 (65535)
pixels are set to 0.0 in the tensor; the nodata mask is propagated to the
output so those pixels are labelled NODATA_UINT8 (255) rather than a class.

Public API
----------
load_model(weights_path, device=None)  → nn.Module (eval mode)
    The architecture is read from model_info.json in the folder of the weights
    (written by train.py); without that file the network is U-Net /
    efficientnet-b2, the architecture of all earlier checkpoints.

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

import json
import sys
from pathlib import Path

_here = Path(__file__).resolve().parent
sys.path.insert(0, str(_here))

import numpy as np
import torch
import segmentation_models_pytorch as smp

import configs as C
from postprocess import probs_to_classes

# ── Preprocessing ─────────────────────────────────────────────────────────────

def _chip_to_tensor(arr_hwc):
    """(H, W, C) uint16 chip → (C, H, W) float32 tensor in [0, 1].

    Divides by SCALE_FACTOR (10000). NoData pixels (NODATA_UINT16) are set
    to 0.0 so they do not produce out-of-range activations in the encoder.
    """
    arr    = arr_hwc.astype(np.float32)
    nodata = arr == C.NODATA_UINT16
    arr    = np.clip(arr / C.SCALE_FACTOR, 0.0, 1.0)
    arr[nodata] = 0.0
    return torch.from_numpy(arr.transpose(2, 0, 1))


# ── Model ─────────────────────────────────────────────────────────────────────

MODEL_INFO_FILE = "model_info.json"
# Architecture of checkpoints saved before model_info.json existed
DEFAULT_MODEL_INFO = {"arch": "Unet", "encoder": "efficientnet-b2", "decoder_attention": None}
ARCHS = {"Unet": smp.Unet, "UnetPlusPlus": smp.UnetPlusPlus}


def build_network(info, encoder_weights=None):
    """smp network from {arch, encoder, decoder_attention} (see configs.py).

    encoder_weights: "imagenet" (pretrained; smp adapts the first convolution
    from 3 to 20 input channels) or None (random, before loading a checkpoint).
    """
    return ARCHS[info["arch"]](
        encoder_name=info["encoder"],
        encoder_weights=encoder_weights,
        decoder_attention_type=info.get("decoder_attention"),
        in_channels=C.NUM_BANDS * 2,   # 10 before + 10 after
        classes=C.NUM_CLASSES,
        activation=None,               # raw logits
    )


def read_model_info(weights_path):
    """Architecture of a checkpoint: model_info.json next to it, else the default."""
    path = Path(weights_path).parent / MODEL_INFO_FILE
    if path.is_file():
        return {**DEFAULT_MODEL_INFO, **json.loads(path.read_text())}
    return dict(DEFAULT_MODEL_INFO)


def load_model(weights_path, device=None):
    """Load a model from a .pth checkpoint (a state_dict); return in eval mode.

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
    model = build_network(read_model_info(weights_path)).to(device)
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
    before_batch  : list of (H, W, C) uint16 arrays
    after_batch   : list of (H, W, C) uint16 arrays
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
        pred   = probs_to_classes(probs, C.CLASS_NAMES,
                                  C.CUTS_THRESHOLD, C.FIRES_THRESHOLD)  # (B, H, W)

    labels = pred.cpu().numpy().astype(np.uint8)
    labels[nodata_mask] = C.NODATA_UINT8
    return labels
