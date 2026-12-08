# weights/

Place `best_model.pth` here — the checkpoint saved by `scripts/deep_classification_training/train.py`
from `C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\checkpoints_effb2\best_model.pth`.

`configs.py` points to this file by default via `Test_weight_path`.

(june 18) Previous models assumed bands in order B12, ..., B2

Now the model expects regular band order B2, ..., B12

Most recent version: trained with all 179 vchips, adding many new vchips where no change was detected