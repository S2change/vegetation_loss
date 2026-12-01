"""
train.py

Trains the EfficientNet-B2 U-Net for vegetation-loss change detection.

Writes a results file per run to RESULTS_DIR, named
<YYYYmmdd_HHMMSS>[_job<SLURM_JOB_ID>]_train.json (see run_log.py), with the
starting weights, all configuration parameters, the per-epoch history, the
best epoch and the fingerprints of the saved checkpoints. It is rewritten
after every epoch, so it stays usable if the job hits its time limit.

Usage:
    python train.py
"""

import os
import random
import time
from datetime import datetime
import numpy as np
import torch
import torch.nn as nn
from torch.optim import SGD
from torch.optim.lr_scheduler import CosineAnnealingLR

import configs as C
import run_log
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
                if getattr(C, 'FIRES_THRESHOLD', None) is not None:
                    fires_id = next(
                        (k for k, v in C.CLASS_NAMES.items() if v == 'Fires'), None
                    )
                    if fires_id is not None:
                        preds = torch.where(
                            (preds == fires_id) & (probs[:, fires_id] <= C.FIRES_THRESHOLD),
                            torch.zeros_like(preds),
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


def _val_metrics_dict(va_m):
    """{class: {precision, recall, f1}} rounded for the results file."""
    return {name: {"precision": round(p, 4), "recall": round(r, 4), "f1": round(f, 4)}
            for name, (p, r, f) in va_m.items()}


def main():
    set_seed(C.SEED)
    started = datetime.now()
    t0 = time.time()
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

    resume = getattr(C, 'RESUME_CHECKPOINT', None)
    if resume and os.path.isfile(resume):
        # fingerprint before training, because best_model.pth gets overwritten
        start_weights = {"type": "checkpoint", **run_log.checkpoint_info(resume)}
        model = build_model(encoder_weights=None).to(device)
        model.load_state_dict(torch.load(resume, map_location=device, weights_only=False))
        print(f"Resumed from checkpoint: {resume}")
    else:
        start_weights = {"type": "imagenet"}
        model = build_model(encoder_weights="imagenet").to(device)
        print("Starting from ImageNet pretrained weights")
    n_params = sum(p.numel() for p in model.parameters())
    print(f"Parameters: {n_params:,}")

    ce_loss, dice_loss = build_losses(device)
    optimizer = SGD(model.parameters(), lr=C.LR_INIT,
                    momentum=C.MOMENTUM, weight_decay=C.WEIGHT_DECAY)
    scheduler = CosineAnnealingLR(optimizer, T_max=C.NUM_EPOCHS, eta_min=C.LR_MIN)

    best_score        = -1.0
    epochs_no_improve = 0
    best_path         = os.path.join(C.CHECKPOINT_DIR, "best_model.pth")
    last_path         = os.path.join(C.CHECKPOINT_DIR, "last_model.pth")

    results_file = run_log.results_path(started, "train")
    results = {
        "run": {**run_log.run_info(started, device), "status": "running",
                "elapsed_s": 0.0},
        "start_weights": start_weights,
        "data": {"train_chips": len(train_loader.dataset),
                 "val_chips": len(val_loader.dataset),
                 "parameters": n_params},
        "summary": {"epochs_run": 0, "stopped_early": False,
                    "best_epoch": None, "best_val_score": None, "best_val_metrics": None},
        "checkpoints": {},
        "history": [],
        "config": run_log.config_snapshot(),
    }
    print(f"Results file: {results_file}")

    def save_results(status=None):
        results["run"]["elapsed_s"] = round(time.time() - t0, 1)
        if status:
            results["run"]["status"] = status
        run_log.write_json(results_file, results)

    for epoch in range(1, C.NUM_EPOCHS + 1):
        tr_loss, tr_m = run_epoch(train_loader, model, ce_loss, dice_loss,
                                  optimizer, device, train=True)
        va_loss, va_m = run_epoch(val_loader,   model, ce_loss, dice_loss,
                                  None,         device, train=False)
        scheduler.step()

        cuts_f1  = va_m["Cuts"][2]
        fires_f1 = va_m["Fires"][2]
        score    = sum(w * va_m[cls][2]
                       for cls, w in C.VAL_SCORE_WEIGHTS.items())
        lr       = optimizer.param_groups[0]["lr"]
        print(
            f"Epoch {epoch:02d}/{C.NUM_EPOCHS}  lr={lr:.5f}  "
            f"loss={tr_loss:.4f}/{va_loss:.4f}  "
            f"Cuts  prec/rec/F1 "
            f"{va_m['Cuts'][0]:.3f}/{va_m['Cuts'][1]:.3f}/{cuts_f1:.3f}  "
            f"Fires prec/rec/F1 "
            f"{va_m['Fires'][0]:.3f}/{va_m['Fires'][1]:.3f}/{fires_f1:.3f}  "
            f"score={score:.3f}"
        )

        improved = score > best_score
        results["history"].append({
            "epoch": epoch, "lr": round(lr, 6),
            "train_loss": round(tr_loss, 5), "val_loss": round(va_loss, 5),
            "val": _val_metrics_dict(va_m), "val_score": round(score, 4),
            "improved": improved,
        })
        results["summary"]["epochs_run"] = epoch

        stop = False
        if improved:
            best_score        = score
            epochs_no_improve = 0
            torch.save(model.state_dict(), best_path)
            print(f"  → Saved best model  (val score={best_score:.3f})")
            results["summary"].update(best_epoch=epoch, best_val_score=round(score, 4),
                                      best_val_metrics=_val_metrics_dict(va_m))
            results["checkpoints"]["best"] = run_log.checkpoint_info(best_path)
        else:
            epochs_no_improve += 1
            print(f"  No improvement for {epochs_no_improve}/{C.PATIENCE} epochs")
            if epochs_no_improve >= C.PATIENCE:
                print(f"Early stopping at epoch {epoch} "
                      f"(no val score improvement for {C.PATIENCE} consecutive epochs).")
                results["summary"]["stopped_early"] = True
                stop = True

        save_results()
        if stop:
            break

    torch.save(model.state_dict(), last_path)
    results["checkpoints"]["last"] = run_log.checkpoint_info(last_path)
    save_results(status="early_stopped" if results["summary"]["stopped_early"] else "completed")
    print(f"Done.  Best val score: {best_score:.3f}")
    print(f"Results file: {results_file}")


if __name__ == "__main__":
    main()
