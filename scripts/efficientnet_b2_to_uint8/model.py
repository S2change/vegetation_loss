"""
model.py — EfficientNet-B2 U-Net for dual-stream (before+after) change detection.

The before and after chips (each 10 bands) are channel-stacked into a single
20-channel input.  A single shared encoder sees the full temporal context; the
U-Net decoder produces per-pixel class logits.

Requires:  pip install segmentation-models-pytorch
"""

import segmentation_models_pytorch as smp

import configs as C


def build_model(encoder_weights="imagenet"):
    """
    Returns an smp.Unet with EfficientNet-B2 encoder.

    encoder_weights:
        "imagenet" — pretrained; smp adapts the first conv from 3→20 channels
                     by averaging the pretrained weights across the new channels.
        None       — random initialisation (use when loading a checkpoint).
    """
    model = smp.Unet(
        encoder_name="efficientnet-b2",
        encoder_weights=encoder_weights,
        in_channels=C.NUM_BANDS * 2,   # 10 before + 10 after
        classes=C.NUM_CLASSES,
        activation=None,               # raw logits; softmax applied in loss/predict
    )
    return model
