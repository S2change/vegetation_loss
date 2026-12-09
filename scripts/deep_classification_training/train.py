"""
train.py

Trains the EfficientNet-B2 U-Net for vegetation-loss change detection.

Writes a results file per run to RESULTS_DIR, named
<YYYYmmdd_HHMMSS>[_job<SLURM_JOB_ID>][_<RUN_NAME>]_train.json (see run_log.py),
with the starting weights, all configuration parameters, the per-epoch history,
the best epoch and the fingerprints of the saved checkpoints. It is rewritten
after every epoch, so it stays usable if the job hits its time limit.

The best epoch maximises the validation F-beta of VAL_SCORE_CLASS among the
epochs that reach VAL_MIN_F1 (configs.py). With EMA_DECAY set, validation and
the saved checkpoints use the moving average of the weights, not the raw ones.

With CV_FOLD set (configs.py), training uses the pooled training_data +
validation_data chips outside that cross-validation fold and validates on the
fold (sweeps/make_cv_folds.py, sweeps/make_cv_grid.py, evaluate_cv.py).

Resuming: after every epoch the complete training state (model, optimizer,
learning-rate schedule, random generators, best score, early-stopping counter
and results so far) is saved to CHECKPOINT_DIR/resume_state.pth. Started again
in the same CHECKPOINT_DIR, train.py continues an unfinished run from the next
epoch, with the same settings (it refuses if they changed) and the same results
file. A finished named run is not trained again; a finished unnamed run starts
a new training. Delete resume_state.pth to start a run over.

Usage:
    python train.py
    EFFB2_RUN_NAME=tv0.5-0.5 EFFB2_OVERRIDES='{"TVERSKY_PARAMS": {"1": [0.5, 0.5]}}' python train.py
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
from torch.optim.swa_utils import AveragedModel, get_ema_multi_avg_fn

import configs as C
import run_log
from torch.utils.data import DataLoader
from dataset import ChangeDetectionDataset, cv_datasets
from model import build_model, model_info
from predict import MODEL_INFO_FILE
from losses import build_losses, combined_loss
from postprocess import postprocess_prediction, probs_to_classes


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


def fbeta(prec, rec, beta):
    b2 = beta * beta
    return (1 + b2) * prec * rec / (b2 * prec + rec + 1e-8)


def val_score(va_m):
    """(score, eligible): F-beta of VAL_SCORE_CLASS, and whether every class
    in VAL_MIN_F1 reaches its minimum F1."""
    prec, rec, _ = va_m[C.VAL_SCORE_CLASS]
    eligible = all(va_m[name][2] >= f1_min for name, f1_min in C.VAL_MIN_F1.items())
    return fbeta(prec, rec, C.VAL_SCORE_BETA), eligible


def run_epoch(loader, model, ce_loss, dice_loss, optimizer, device, train, ema=None):
    """One pass over loader. Training also updates the weight average `ema`
    (if any) after every optimizer step."""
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
                if ema is not None:
                    ema.update_parameters(model)

            total_loss += loss.item()

            with torch.no_grad():
                probs = torch.softmax(logits, dim=1)
                preds = probs_to_classes(probs, C.CLASS_NAMES,
                                         C.CUTS_THRESHOLD, C.FIRES_THRESHOLD)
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


# ── Checkpoints and resumable state ───────────────────────────────────────────

def _atomic_save(obj, path):
    """torch.save via a temporary file, so a killed job never leaves a broken file."""
    tmp = f"{path}.tmp"
    torch.save(obj, tmp)
    os.replace(tmp, path)


def _rng_state():
    return {"python": random.getstate(), "numpy": np.random.get_state(),
            "torch": torch.get_rng_state(),
            "cuda": torch.cuda.get_rng_state_all() if torch.cuda.is_available() else None}


def _set_rng_state(s):
    random.setstate(s["python"])
    np.random.set_state(s["numpy"])
    # RNG states must be CPU byte tensors; torch.load(map_location=cuda) moved them to the GPU
    torch.set_rng_state(s["torch"].cpu())
    if s["cuda"] is not None and torch.cuda.is_available():
        torch.cuda.set_rng_state_all([t.cpu() for t in s["cuda"]])


def _config_differences(saved, current):
    keys = sorted(set(saved) | set(current))
    return [k for k in keys if saved.get(k) != current.get(k)]


def main():
    set_seed(C.SEED)
    started = datetime.now()
    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    print(f"Device: {device}")
    print(f"Run: {C.RUN_NAME or '(unnamed)'}  overrides: {C.OVERRIDES or 'none'}")
    print(f"Checkpoints: {C.CHECKPOINT_DIR}")

    os.makedirs(C.CHECKPOINT_DIR, exist_ok=True)
    best_path  = os.path.join(C.CHECKPOINT_DIR, "best_model.pth")
    last_path  = os.path.join(C.CHECKPOINT_DIR, "last_model.pth")
    state_path = os.path.join(C.CHECKPOINT_DIR, "resume_state.pth")

    # ── Resume an unfinished run? ─────────────────────────────────────────────
    state = None
    if os.path.isfile(state_path):
        state = torch.load(state_path, map_location=device, weights_only=False)
        if state["finished"]:
            if C.RUN_NAME:
                print(f"Run {C.RUN_NAME!r} already finished ({state['results']['run']['status']}); "
                      f"nothing to do. Delete {state_path} to train it again.")
                return
            state = None   # unnamed run: a finished run is not resumed; train anew
        else:
            diff = _config_differences(state["results"]["config"], run_log.config_snapshot())
            if diff:
                raise SystemExit(
                    f"{state_path} was saved with different settings ({', '.join(diff)}).\n"
                    f"Restore them to continue that run, or delete the file to start over.")

    if C.CV_FOLD is None:
        train_ds = ChangeDetectionDataset(C.TRAIN_PATH_A, C.TRAIN_PATH_B, C.TRAIN_PATH_LB, augment=True)
        val_ds   = ChangeDetectionDataset(C.VAL_PATH_A, C.VAL_PATH_B, C.VAL_PATH_LB, augment=False)
        cv_info  = None
    else:   # validate on fold CV_FOLD of the pooled training + validation chips
        train_ds, val_ds = cv_datasets(C.CV_FOLD)
        cv_info = {"fold": C.CV_FOLD, "folds_file": run_log.checkpoint_info(C.CV_FOLDS_FILE)}
        print(f"Cross-validation fold {C.CV_FOLD} of {C.CV_FOLDS_FILE}")
    train_loader = DataLoader(train_ds, batch_size=C.BATCH_SIZE, shuffle=True,
                              num_workers=4, pin_memory=True)
    val_loader = DataLoader(val_ds, batch_size=C.BATCH_SIZE, shuffle=False,
                            num_workers=4, pin_memory=True)
    print(f"Train: {len(train_loader.dataset)}  Val: {len(val_loader.dataset)}")

    resume = getattr(C, 'RESUME_CHECKPOINT', None)
    if state is not None:
        model = build_model(encoder_weights=None).to(device)
        model.load_state_dict(state["model"])
        start_weights = None
    elif resume and os.path.isfile(resume):
        # fingerprint before training, because best_model.pth gets overwritten
        start_weights = {"type": "checkpoint", **run_log.checkpoint_info(resume)}
        model = build_model(encoder_weights=None).to(device)
        model.load_state_dict(torch.load(resume, map_location=device, weights_only=False))
        print(f"Starting from checkpoint: {resume}")
    else:
        start_weights = {"type": "imagenet"}
        model = build_model(encoder_weights="imagenet").to(device)
        print("Starting from ImageNet pretrained weights")
    # Exponential moving average of the weights (EMA_DECAY): validated and saved
    # instead of the raw weights. use_buffers also averages the batch-norm statistics.
    ema = (AveragedModel(model, multi_avg_fn=get_ema_multi_avg_fn(C.EMA_DECAY), use_buffers=True)
           if C.EMA_DECAY else None)
    if ema is not None:
        if state is not None:
            ema.load_state_dict(state["ema"])   # saved by every run with EMA_DECAY set
        print(f"Weight averaging: EMA decay {C.EMA_DECAY}")
    eval_model = ema.module if ema is not None else model   # the weights validated and saved
    # The architecture, next to the checkpoints, so predict.load_model can rebuild it
    run_log.write_json(os.path.join(C.CHECKPOINT_DIR, MODEL_INFO_FILE), model_info())
    print(f"Model: {C.ARCH} / {C.ENCODER}"
          + (f" / decoder attention {C.DECODER_ATTENTION}" if C.DECODER_ATTENTION else ""))
    n_params = sum(p.numel() for p in model.parameters())
    print(f"Parameters: {n_params:,}")

    ce_loss, dice_loss = build_losses(device)
    optimizer = SGD(model.parameters(), lr=C.LR_INIT,
                    momentum=C.MOMENTUM, weight_decay=C.WEIGHT_DECAY)
    scheduler = CosineAnnealingLR(optimizer, T_max=C.NUM_EPOCHS, eta_min=C.LR_MIN)

    if state is not None:
        optimizer.load_state_dict(state["optimizer"])
        scheduler.load_state_dict(state["scheduler"])
        _set_rng_state(state["rng"])
        start_epoch       = state["epoch"] + 1
        best_score        = state["best_score"]
        epochs_no_improve = state["epochs_no_improve"]
        results_file      = state["results_file"]
        results           = state["results"]
        t0 = time.time() - results["run"]["elapsed_s"]   # elapsed time adds up over the parts
        results["run"]["status"] = "running"
        results.setdefault("resumes", []).append({
            "from_epoch": start_epoch, "at": started.isoformat(timespec="seconds"),
            "host": run_log.run_info(started, device)["host"],
            "slurm_job_id": os.environ.get("SLURM_JOB_ID"),
        })
        print(f"Resuming from {state_path} at epoch {start_epoch}/{C.NUM_EPOCHS} "
              f"(best val score so far {best_score:.3f})")
    else:
        start_epoch       = 1
        best_score        = -1.0
        epochs_no_improve = 0
        t0 = time.time()
        results_file = str(run_log.results_path(started, "train"))
        results = {
            "run": {**run_log.run_info(started, device), "status": "running",
                    "elapsed_s": 0.0},
            "start_weights": start_weights,
            "data": {"train_chips": len(train_loader.dataset),
                     "val_chips": len(val_loader.dataset),
                     "parameters": n_params, "cv": cv_info},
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

    def save_state(epoch, finished):
        """Everything needed to continue after `epoch`: written after every epoch."""
        results["run"]["elapsed_s"] = round(time.time() - t0, 1)
        _atomic_save({
            "epoch": epoch, "finished": finished,
            "model": model.state_dict(), "optimizer": optimizer.state_dict(),
            "ema": ema.state_dict() if ema is not None else None,
            "scheduler": scheduler.state_dict(), "rng": _rng_state(),
            "best_score": best_score, "epochs_no_improve": epochs_no_improve,
            "results_file": results_file, "results": results,
        }, state_path)
        # plain-text progress, read by the .sbatch scripts to requeue only after progress
        with open(os.path.join(C.CHECKPOINT_DIR, "epochs_done.txt"), "w") as f:
            f.write(f"{epoch}\n")

    stop = results["summary"]["stopped_early"]
    for epoch in range(start_epoch, C.NUM_EPOCHS + 1):
        if stop:
            break
        tr_loss, tr_m = run_epoch(train_loader, model, ce_loss, dice_loss,
                                  optimizer, device, train=True, ema=ema)
        va_loss, va_m = run_epoch(val_loader,   eval_model, ce_loss, dice_loss,
                                  None,         device, train=False)
        scheduler.step()

        cuts_f1  = va_m["Cuts"][2]
        fires_f1 = va_m["Fires"][2]
        score, eligible = val_score(va_m)
        lr       = optimizer.param_groups[0]["lr"]
        print(
            f"Epoch {epoch:02d}/{C.NUM_EPOCHS}  lr={lr:.5f}  "
            f"loss={tr_loss:.4f}/{va_loss:.4f}  "
            f"Cuts  prec/rec/F1 "
            f"{va_m['Cuts'][0]:.3f}/{va_m['Cuts'][1]:.3f}/{cuts_f1:.3f}  "
            f"Fires prec/rec/F1 "
            f"{va_m['Fires'][0]:.3f}/{va_m['Fires'][1]:.3f}/{fires_f1:.3f}  "
            f"score={score:.3f}" + ("" if eligible else "  (below VAL_MIN_F1)")
        )

        improved = eligible and score > best_score
        results["history"].append({
            "epoch": epoch, "lr": round(lr, 6),
            "train_loss": round(tr_loss, 5), "val_loss": round(va_loss, 5),
            "val": _val_metrics_dict(va_m), "val_score": round(score, 4),
            "eligible": eligible, "improved": improved,
        })
        results["summary"]["epochs_run"] = epoch

        if improved:
            best_score        = score
            epochs_no_improve = 0
            _atomic_save(eval_model.state_dict(), best_path)
            print(f"  → Saved best model  (val score={best_score:.3f})")
            results["summary"].update(best_epoch=epoch, best_val_score=round(score, 4),
                                      best_val_metrics=_val_metrics_dict(va_m))
            results["checkpoints"]["best"] = run_log.checkpoint_info(best_path)
        elif best_score < 0:
            print("  No eligible epoch yet: early stopping waits")
        else:
            epochs_no_improve += 1
            if C.PATIENCE is None:
                print(f"  No improvement for {epochs_no_improve} epochs (no early stopping)")
            else:
                print(f"  No improvement for {epochs_no_improve}/{C.PATIENCE} epochs"
                      + ("" if epoch >= C.EARLY_STOP_START
                         else f" (early stopping only from epoch {C.EARLY_STOP_START})"))
            if (C.PATIENCE is not None and epochs_no_improve >= C.PATIENCE
                    and epoch >= C.EARLY_STOP_START):
                print(f"Early stopping at epoch {epoch} "
                      f"(no val score improvement for {C.PATIENCE} consecutive epochs).")
                results["summary"]["stopped_early"] = True
                stop = True

        save_state(epoch, finished=False)
        save_results()

    _atomic_save(eval_model.state_dict(), last_path)
    results["checkpoints"]["last"] = run_log.checkpoint_info(last_path)
    status = "early_stopped" if results["summary"]["stopped_early"] else "completed"
    results["run"]["status"] = status
    save_state(results["summary"]["epochs_run"], finished=True)
    with open(os.path.join(C.CHECKPOINT_DIR, "epochs_done.txt"), "w") as f:
        f.write("finished\n")   # the .sbatch scripts then do not requeue
    save_results(status=status)
    if best_score < 0:
        print(f"Done.  No epoch reached VAL_MIN_F1 {C.VAL_MIN_F1}: no best_model.pth saved")
    else:
        print(f"Done.  Best val score: {best_score:.3f}")
    print(f"Results file: {results_file}")


if __name__ == "__main__":
    main()
