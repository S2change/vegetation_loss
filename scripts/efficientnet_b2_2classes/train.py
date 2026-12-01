"""
train.py

Trains the EfficientNet-B2 U-Net for vegetation-loss change detection.

Usage:
    python train.py
"""

import os
import random
import numpy as np
import torch
import torch.nn as nn
from torch.optim import SGD
from torch.optim.lr_scheduler import CosineAnnealingLR

import configs as C
from dataset import build_loaders
from model import build_model
from losses import build_losses, combined_loss


def set_seed(seed):
    random.seed(seed)
    np.random.seed(seed)
    torch.manual_seed(seed)
    if torch.cuda.is_available():
        torch.cuda.manual_seed_all(seed)


def compute_f1(preds, targets, cls):
    p  = preds  == cls
    t  = targets == cls
    tp = (p & t).sum().item()
    fp = (p & ~t).sum().item()
    fn = (~p & t).sum().item()
    prec = tp / (tp + fp + 1e-8)
    rec  = tp / (tp + fn + 1e-8)
    f1   = 2 * prec * rec / (prec + rec + 1e-8)
    return prec, rec, f1


def run_epoch(loader, model, ce_loss, dice_loss, optimizer, device, train):
    model.train(train)
    total_loss = 0.0
    all_preds, all_tgts = [], []

    ctx = torch.enable_grad() if train else torch.no_grad()
    with ctx:
        for x, labels in loader:
            x      = x.to(device)
            labels = labels.to(device)
            logits = model(x)                              # (B, C, H, W)

            loss = combined_loss(logits, labels, ce_loss, dice_loss)

            if train:
                optimizer.zero_grad()
                loss.backward()
                nn.utils.clip_grad_norm_(model.parameters(), max_norm=1.0)
                optimizer.step()

            total_loss += loss.item()

            with torch.no_grad():
                probs = torch.softmax(logits, dim=1)
                preds = logits.argmax(dim=1)
                if C.CUTS_THRESHOLD is not None:
                    preds = torch.where(
                        probs[:, 1] > C.CUTS_THRESHOLD,
                        torch.ones_like(preds),
                        preds,
                    )
                all_preds.append(preds.cpu())
                all_tgts.append(labels.cpu())

    all_preds = torch.cat(all_preds)
    all_tgts  = torch.cat(all_tgts)
    metrics   = {name: compute_f1(all_preds, all_tgts, cls)
                 for cls, name in C.CLASS_NAMES.items()}
    return total_loss / len(loader), metrics


def main():
    set_seed(C.SEED)
    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    print(f"Device: {device}")

    os.makedirs(C.CHECKPOINT_DIR, exist_ok=True)

    train_loader, val_loader = build_loaders(
        C.TRAIN_PATH_A, C.TRAIN_PATH_B, C.TRAIN_PATH_LB,
        C.BATCH_SIZE, C.VAL_SPLIT, C.SEED,
    )
    print(f"Train: {len(train_loader.dataset)}  Val: {len(val_loader.dataset)}")

    model = build_model(encoder_weights="imagenet").to(device)
    n_params = sum(p.numel() for p in model.parameters())
    print(f"Parameters: {n_params:,}")

    ce_loss, dice_loss = build_losses(device)
    optimizer = SGD(model.parameters(), lr=C.LR_INIT,
                    momentum=C.MOMENTUM, weight_decay=C.WEIGHT_DECAY)
    scheduler = CosineAnnealingLR(optimizer, T_max=C.NUM_EPOCHS, eta_min=C.LR_MIN)

    best_burned_f1 = -1.0
    best_path      = os.path.join(C.CHECKPOINT_DIR, "best_model.pth")

    for epoch in range(1, C.NUM_EPOCHS + 1):
        tr_loss, tr_m = run_epoch(train_loader, model, ce_loss, dice_loss,
                                  optimizer, device, train=True)
        va_loss, va_m = run_epoch(val_loader,   model, ce_loss, dice_loss,
                                  None,         device, train=False)
        scheduler.step()

        burned_f1 = va_m["Burned"][2]
        lr        = optimizer.param_groups[0]["lr"]
        print(
            f"Epoch {epoch:02d}/{C.NUM_EPOCHS}  lr={lr:.5f}  "
            f"loss={tr_loss:.4f}/{va_loss:.4f}  "
            f"Burned prec/rec/F1 "
            f"{va_m['Burned'][0]:.3f}/{va_m['Burned'][1]:.3f}/{burned_f1:.3f}"
        )

        if burned_f1 > best_burned_f1:
            best_burned_f1 = burned_f1
            torch.save(model.state_dict(), best_path)
            print(f"  → Saved best model  (val Burned F1={best_burned_f1:.3f})")

    torch.save(model.state_dict(), os.path.join(C.CHECKPOINT_DIR, "last_model.pth"))
    print(f"Done.  Best val Burned F1: {best_burned_f1:.3f}")


if __name__ == "__main__":
    main()
