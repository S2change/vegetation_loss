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
from torch.utils.data import DataLoader
from dataset import ChangeDetectionDataset
from model import build_model
from losses import build_losses, combined_loss
from postprocess import postprocess_prediction


def set_seed(seed):
    random.seed(seed)
    np.random.seed(seed)
    torch.manual_seed(seed)
    if torch.cuda.is_available():
        torch.cuda.manual_seed_all(seed)


def compute_f1(preds, targets, cls):
    valid = targets != 255
    p  = (preds  == cls) & valid
    t  = (targets == cls) & valid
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
                if not train:
                    preds_np = preds.cpu().numpy()
                    preds_pp = np.stack([
                        postprocess_prediction(preds_np[i].astype(np.uint8),
                                               C.MIN_PATCH_SIZE, C.CLOSING_RADIUS_PARAMS,
                                               C.CLOSING_RADIUS_DEFAULT)
                        for i in range(preds_np.shape[0])
                    ])
                    all_preds.append(torch.from_numpy(preds_pp.astype(np.int64)))
                else:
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

    train_loader = DataLoader(
        ChangeDetectionDataset(C.TRAIN_PATH_A, C.TRAIN_PATH_B, C.TRAIN_PATH_LB, augment=True),
        batch_size=C.BATCH_SIZE, shuffle=True, num_workers=4, pin_memory=True,
    )
    val_loader = DataLoader(
        ChangeDetectionDataset(C.VAL_PATH_A, C.VAL_PATH_B, C.VAL_PATH_LB, augment=False),
        batch_size=C.BATCH_SIZE, shuffle=False, num_workers=4, pin_memory=True,
    )
    print(f"Train: {len(train_loader.dataset)}  Val: {len(val_loader.dataset)}")

    model = build_model(encoder_weights="imagenet").to(device)
    n_params = sum(p.numel() for p in model.parameters())
    print(f"Parameters: {n_params:,}")

    ce_loss, dice_loss = build_losses(device)
    optimizer = SGD(model.parameters(), lr=C.LR_INIT,
                    momentum=C.MOMENTUM, weight_decay=C.WEIGHT_DECAY)
    scheduler = CosineAnnealingLR(optimizer, T_max=C.NUM_EPOCHS, eta_min=C.LR_MIN)

    best_cuts_f1      = -1.0
    epochs_no_improve = 0
    best_path         = os.path.join(C.CHECKPOINT_DIR, "best_model.pth")

    for epoch in range(1, C.NUM_EPOCHS + 1):
        tr_loss, tr_m = run_epoch(train_loader, model, ce_loss, dice_loss,
                                  optimizer, device, train=True)
        va_loss, va_m = run_epoch(val_loader,   model, ce_loss, dice_loss,
                                  None,         device, train=False)
        scheduler.step()

        cuts_f1 = va_m["Cuts"][2]
        lr      = optimizer.param_groups[0]["lr"]
        print(
            f"Epoch {epoch:02d}/{C.NUM_EPOCHS}  lr={lr:.5f}  "
            f"loss={tr_loss:.4f}/{va_loss:.4f}  "
            f"Cuts  prec/rec/F1 "
            f"{va_m['Cuts'][0]:.3f}/{va_m['Cuts'][1]:.3f}/{cuts_f1:.3f}  "
            f"Fires prec/rec/F1 "
            f"{va_m['Fires'][0]:.3f}/{va_m['Fires'][1]:.3f}/{va_m['Fires'][2]:.3f}"
        )

        if cuts_f1 > best_cuts_f1:
            best_cuts_f1      = cuts_f1
            epochs_no_improve = 0
            torch.save(model.state_dict(), best_path)
            print(f"  → Saved best model  (val Cuts F1={best_cuts_f1:.3f})")
        else:
            epochs_no_improve += 1
            print(f"  No improvement for {epochs_no_improve}/{C.PATIENCE} epochs")
            if epochs_no_improve >= C.PATIENCE:
                print(f"Early stopping at epoch {epoch} "
                      f"(no val Cuts F1 improvement for {C.PATIENCE} consecutive epochs).")
                break

    torch.save(model.state_dict(), os.path.join(C.CHECKPOINT_DIR, "last_model.pth"))
    print(f"Done.  Best val Cuts F1: {best_cuts_f1:.3f}")


if __name__ == "__main__":
    main()
