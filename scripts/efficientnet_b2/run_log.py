"""
run_log.py — helpers for the per-run results files written by train.py and test.py.

Each run writes one JSON file to configs.RESULTS_DIR named
    <YYYYmmdd_HHMMSS>[_job<SLURM_JOB_ID>][_<RUN_NAME>]_<kind>.json   (kind = train | test | ppsweep)
recording when and where it ran, the checkpoint(s) involved, the metrics and
a snapshot of every setting in configs.py.

Checkpoints are identified by a short SHA-256 fingerprint ("sha256_12"): the
fingerprint of best_model.pth in a train file matches the one in the test file
of the run that evaluated that model, even after best_model.pth is overwritten.
"""

import hashlib
import json
import os
import platform
from datetime import datetime
from pathlib import Path

import torch

import configs as C


def config_snapshot():
    """All upper-case settings in configs.py, as JSON-friendly values."""
    def clean(v):
        if isinstance(v, dict):
            return {str(k): clean(x) for k, x in v.items()}
        if isinstance(v, (list, tuple)):
            return [clean(x) for x in v]
        if v is None or isinstance(v, (bool, int, float, str)):
            return v
        return str(v)
    return {k: clean(getattr(C, k)) for k in dir(C)
            if k.isupper() and not k.startswith("_")}


def checkpoint_info(path):
    """Path, modification time and short SHA-256 of a checkpoint file."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return {"path": str(path),
            "modified": datetime.fromtimestamp(os.path.getmtime(path)).isoformat(timespec="seconds"),
            "sha256_12": h.hexdigest()[:12]}


def run_info(started, device):
    """When and where the run happened."""
    return {
        "started": started.isoformat(timespec="seconds"),
        "host": platform.node(),
        "slurm_job_id": os.environ.get("SLURM_JOB_ID"),
        "slurm_array": (f"{os.environ['SLURM_ARRAY_JOB_ID']}_{os.environ['SLURM_ARRAY_TASK_ID']}"
                        if os.environ.get("SLURM_ARRAY_JOB_ID") else None),
        "run_name": C.RUN_NAME,
        "overrides": C.OVERRIDES,
        "device": str(device),
        "gpu": torch.cuda.get_device_name(0) if device.type == "cuda" else None,
    }


def results_path(started, kind):
    """RESULTS_DIR/<YYYYmmdd_HHMMSS>[_job<id>][_<RUN_NAME>]_<kind>.json (folder is created)."""
    job_id = os.environ.get("SLURM_JOB_ID")
    name = (started.strftime("%Y%m%d_%H%M%S") + (f"_job{job_id}" if job_id else "")
            + (f"_{C.RUN_NAME}" if C.RUN_NAME else "") + f"_{kind}.json")
    out_dir = Path(C.RESULTS_DIR)
    out_dir.mkdir(parents=True, exist_ok=True)
    return out_dir / name


def write_json(path, obj):
    """Write via a temporary file so a killed job never leaves a half-written file."""
    tmp = Path(str(path) + ".tmp")
    with open(tmp, "w") as f:
        json.dump(obj, f, indent=2)
    os.replace(tmp, path)
