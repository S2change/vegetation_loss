"""
losses.py — CE + log-cosh Tversky Dice loss, matching the bacdm loss design.

Combined loss = CE_WEIGHT * CE  +  (1 - CE_WEIGHT) * TverskyDice

Tversky Dice skips the background class (index 0) and applies per-class
alpha/beta parameters to control the recall/precision trade-off.
"""

import torch
import torch.nn as nn
import torch.nn.functional as F

import configs as C


class TverskyDiceLoss(nn.Module):
    """Log-cosh Tversky loss averaged over foreground classes."""

    def __init__(self, num_classes, tversky_params, tversky_default, smooth=1.0):
        super().__init__()
        self.num_classes    = num_classes
        self.tversky_params = tversky_params     # {cls_idx: (alpha, beta)}
        self.default        = tversky_default    # (alpha, beta) fallback
        self.smooth         = smooth

    def forward(self, logits, targets):
        # logits : (B, C, H, W)
        # targets: (B, H, W) long, values 0..num_classes-1; 255 = nodata (ignored)
        probs = F.softmax(logits, dim=1)
        valid = (targets != 255).float()              # (B, H, W) mask
        loss  = torch.tensor(0.0, device=logits.device)
        for c in range(1, self.num_classes):          # skip background
            alpha, beta = self.tversky_params.get(c, self.default)
            p_c = probs[:, c] * valid                 # zero out nodata pixels
            t_c = (targets == c).float()              # nodata pixels are 0 here (not c)
            tp  = (p_c * t_c).sum()
            fp  = (p_c * (1.0 - t_c)).sum()
            fn  = ((1.0 - p_c) * t_c * valid).sum()  # nodata excluded from fn too
            tversky      = (tp + self.smooth) / (tp + alpha * fn + beta * fp + self.smooth)
            tversky_loss = 1.0 - tversky
            loss         = loss + torch.log(torch.cosh(tversky_loss))
        return loss / (self.num_classes - 1)


def build_losses(device):
    weights  = torch.tensor(C.CLASS_WEIGHTS, dtype=torch.float32, device=device)
    ce_loss  = nn.CrossEntropyLoss(weight=weights, ignore_index=255)
    dice_loss = TverskyDiceLoss(
        C.NUM_CLASSES, C.TVERSKY_PARAMS, C.TVERSKY_DEFAULT,
    ).to(device)
    return ce_loss, dice_loss


def combined_loss(logits, labels, ce_loss, dice_loss):
    return C.CE_WEIGHT * ce_loss(logits, labels) + \
           (1.0 - C.CE_WEIGHT) * dice_loss(logits, labels)
