"""
describe_hdf5.py — print the structure, attributes, and dataset metadata of an HDF5 file.

Usage:
    python describe_hdf5.py <path_to_hdf5>
"""

import sys
import h5py
import numpy as np


def describe(path):
    with h5py.File(path, "r") as f:
        print(f"File: {path}")
        _print_attrs("  ", f)
        f.visititems(_visitor)


def _print_attrs(indent, node):
    for key, val in node.attrs.items():
        print(f"{indent}attr  {key!r}: {val!r}")


def _visitor(name, obj):
    if isinstance(obj, h5py.Group):
        print(f"\nGroup: /{name}")
        _print_attrs("  ", obj)
    elif isinstance(obj, h5py.Dataset):
        ds = obj
        print(f"\nDataset: /{name}")
        print(f"  shape : {ds.shape}")
        print(f"  dtype : {ds.dtype}")
        print(f"  chunks: {ds.chunks}")
        print(f"  compression: {ds.compression}  opts={ds.compression_opts}")
        _print_attrs("  ", ds)
        # Show a small data sample (first few values along each axis)
        try:
            if ds.size > 0:
                idx = tuple(slice(0, min(3, s)) for s in ds.shape)
                sample = ds[idx]
                print(f"  sample (first 3 per dim): {sample}")
                flat = ds[idx].ravel()
                valid = flat[flat != 65535] if ds.dtype.kind in ("u", "i") else flat
                if valid.size:
                    print(f"  min/max (sample): {np.min(valid):.4g} / {np.max(valid):.4g}")
        except Exception as e:
            print(f"  [could not read sample: {e}]")


if __name__ == "__main__":
    path= r"H:\outputs_ROI\hdf5\T29SNB\hdf5\T29SNB.h5"
    describe(path)
