"""
dataset.py — data loading for the EfficientNet-B2 change-detection model.

Each sample returns:
  x      : (20, 256, 256) float32 tensor  — [0, 1] reflectance (before+after bands stacked)
  label  : (256, 256)     int64 tensor    — remapped class indices 0-2 (255 = nodata/ignore)
"""

import json
import os
import random
import numpy as np
import rasterio
import torch
from torch.utils.data import ConcatDataset, Dataset, DataLoader, Subset
import torchvision.transforms.functional as TF
from PIL import Image

import configs as C

_REMAP = np.array(C.CLASS_REMAP, dtype=np.uint8)


def _read_tif(path):
    """Return (H, W, C) uint16 numpy array."""
    with rasterio.open(path) as src:
        arr = src.read()               # (C, H, W)
    if arr.shape[0] != C.NUM_BANDS:
        raise ValueError(
            f"Expected {C.NUM_BANDS} bands in {path!r}, got {arr.shape[0]}"
        )
    return arr.transpose(1, 2, 0)


def chip_to_tensor(chip_hwc_uint16):
    """(H, W, C) uint16 → (C, H, W) float32 tensor in [0, 1].

    Divides by SCALE_FACTOR (10000). NoData pixels (NODATA_UINT16) are set
    to 0.0 so they do not produce out-of-range activations in the encoder.
    """
    arr    = chip_hwc_uint16.astype(np.float32)
    nodata = arr == C.NODATA_UINT16
    arr    = np.clip(arr / C.SCALE_FACTOR, 0.0, 1.0)
    arr[nodata] = 0.0
    return torch.from_numpy(arr.transpose(2, 0, 1))


def radiometric_augment(img, params):
    """Random gain / per-band gain / offset / noise on one (bands, H, W) image in [0, 1]
    (see RADIOMETRIC_AUG in configs.py). Pixels that are 0 in every band (NoData) stay 0."""
    if torch.rand(()) >= params.get("p", 1.0):
        return img
    nodata = (img == 0).all(dim=0, keepdim=True)
    g  = params.get("gain", 0.0)
    bg = params.get("band_gain", 0.0)
    o  = params.get("offset", 0.0)
    sd = params.get("noise", 0.0)
    n_bands = img.shape[0]
    factor = (1 + g * (2 * torch.rand(()) - 1)) * (1 + bg * (2 * torch.rand(n_bands, 1, 1) - 1))
    img = img * factor + o * (2 * torch.rand(()) - 1)
    if sd > 0:
        img = img + sd * torch.randn_like(img)
    return img.clamp_(0.0, 1.0).masked_fill_(nodata, 0.0)


class ChangeDetectionDataset(Dataset):
    def __init__(self, path_a, path_b, path_lb, augment=False, keep=None):
        """keep: optional function chip stem → bool; only those chips are used
        (the before, after and label files must then have the same stems)."""
        self.augment = augment

        exts = ('.tif', '.tiff', '.png')
        files_a  = sorted(f for f in os.listdir(path_a)  if f.lower().endswith('.tif'))
        files_b  = sorted(f for f in os.listdir(path_b)  if f.lower().endswith('.tif'))
        files_lb = sorted(f for f in os.listdir(path_lb) if f.lower().endswith(exts))

        assert len(files_a) == len(files_b) == len(files_lb), (
            f"File count mismatch: {len(files_a)} before, "
            f"{len(files_b)} after, {len(files_lb)} labels"
        )
        if keep is not None:
            stems = [os.path.splitext(f)[0] for f in files_a]
            for other in (files_b, files_lb):
                if stems != [os.path.splitext(f)[0] for f in other]:
                    raise ValueError(f"before / after / label chip names differ in {path_a}")
            idx = [i for i, s in enumerate(stems) if keep(s)]
            files_a, files_b, files_lb = ([fs[i] for i in idx]
                                          for fs in (files_a, files_b, files_lb))
        self.stems = [os.path.splitext(f)[0] for f in files_a]

        self.paths_a  = [os.path.join(path_a,  f) for f in files_a]
        self.paths_b  = [os.path.join(path_b,  f) for f in files_b]
        self.paths_lb = [os.path.join(path_lb, f) for f in files_lb]

    def __len__(self):
        return len(self.paths_a)

    def _load_label(self, path):
        lb = np.array(Image.open(path), dtype=np.uint8)  # (H, W)
        nodata = lb == C.NODATA_UINT8
        lb_safe = np.clip(lb, 0, len(_REMAP) - 1)        # safe index for remap
        lb_remapped = _REMAP[lb_safe]
        lb_remapped[nodata] = 255                         # restore nodata as ignore index
        return torch.from_numpy(lb_remapped.astype(np.int64))   # (H, W) long

    def __getitem__(self, idx):
        img_a = chip_to_tensor(_read_tif(self.paths_a[idx]))   # (10, H, W)
        img_b = chip_to_tensor(_read_tif(self.paths_b[idx]))   # (10, H, W)
        label = self._load_label(self.paths_lb[idx])           # (H, W)

        if self.augment and C.RADIOMETRIC_AUG:                 # independently per date
            img_a = radiometric_augment(img_a, C.RADIOMETRIC_AUG)
            img_b = radiometric_augment(img_b, C.RADIOMETRIC_AUG)

        x = torch.cat([img_a, img_b], dim=0)                  # (20, H, W)

        if self.augment:
            if random.random() > 0.5:
                x     = TF.hflip(x)
                label = TF.hflip(label.unsqueeze(0)).squeeze(0)
            if random.random() > 0.5:
                x     = TF.vflip(x)
                label = TF.vflip(label.unsqueeze(0)).squeeze(0)
            k = random.randint(0, 3)
            if k > 0:
                x     = torch.rot90(x,     k, dims=(1, 2))
                label = torch.rot90(label, k, dims=(0, 1))

        return x, label


def split_paths(split):
    """(before, after, label) folders of a data split, e.g. 'training_data'."""
    return tuple(os.path.join(C.working_dir, split, sub) for sub in ("before", "after", "label"))


def load_cv_folds(path=None):
    """The contents of CV_FOLDS_FILE (sweeps/make_cv_folds.py)."""
    with open(path or C.CV_FOLDS_FILE) as f:
        return json.load(f)


def cv_datasets(fold, folds_file=None):
    """(train, val) datasets of cross-validation fold `fold`: the pooled chips of
    the folds file outside / inside that fold. Training chips are augmented."""
    cv = load_cv_folds(folds_file)
    if not 0 <= fold < cv["k"]:
        raise ValueError(f"CV_FOLD {fold} is not in 0..{cv['k'] - 1}")
    folds = cv["folds"]

    def fold_of(stem):
        if stem not in folds:
            raise KeyError(f"Chip {stem} is not in {folds_file or C.CV_FOLDS_FILE}: "
                           f"run sweeps/make_cv_folds.py again")
        return folds[stem]

    def part(in_fold, augment):
        return ConcatDataset([
            ChangeDetectionDataset(*split_paths(s), augment=augment,
                                   keep=lambda stem: (fold_of(stem) == fold) == in_fold)
            for s in cv["pool_splits"]])

    return part(False, True), part(True, False)


def build_loaders(path_a, path_b, path_lb, batch_size, val_split, seed, num_workers=4):
    # Compute a reproducible train/val split once
    dummy = ChangeDetectionDataset(path_a, path_b, path_lb)
    n     = len(dummy)
    n_val = int(n * val_split)
    g     = torch.Generator().manual_seed(seed)
    idx   = torch.randperm(n, generator=g).tolist()
    train_idx, val_idx = idx[n_val:], idx[:n_val]

    train_ds = ChangeDetectionDataset(path_a, path_b, path_lb, augment=True)
    val_ds   = ChangeDetectionDataset(path_a, path_b, path_lb, augment=False)

    train_loader = DataLoader(
        Subset(train_ds, train_idx), batch_size=batch_size,
        shuffle=True, num_workers=num_workers, pin_memory=True,
    )
    val_loader = DataLoader(
        Subset(val_ds, val_idx), batch_size=batch_size,
        shuffle=False, num_workers=num_workers, pin_memory=True,
    )
    return train_loader, val_loader
