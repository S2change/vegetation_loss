"""
model.py — U-Net change-detection network, chosen in configs.py
(ARCH, ENCODER, DECODER_ATTENTION).

The before and after chips (each 10 bands) are channel-stacked into a single
20-channel input. A single shared encoder sees the full temporal context; the
decoder produces per-pixel class logits.

Requires:  pip install segmentation-models-pytorch
"""

import configs as C
from predict import build_network


def model_info():
    """The architecture set in configs.py, as saved in model_info.json."""
    return {"arch": C.ARCH, "encoder": C.ENCODER, "decoder_attention": C.DECODER_ATTENTION}


def build_model(encoder_weights="imagenet"):
    """
    Returns the network set in configs.py.

    encoder_weights:
        "imagenet" — pretrained; smp adapts the first conv from 3→20 channels.
        None       — random initialisation (use when loading a checkpoint).
    """
    return build_network(model_info(), encoder_weights)
