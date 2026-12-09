# Experiment log: model and parameter selection (U-Net change detection, Cuts / Fires)

This log records every training experiment run with this folder's code: the question
it addressed, its design, where its raw results are kept, its results and its
conclusion. It is the source for the model-selection section of the report.

- Raw results: [results/](results/), one file per run, copied from Deucalion with
  [fetch_results.sh](fetch_results.sh). `*_train.json`: settings, per-epoch history,
  best epoch, checkpoint fingerprints. `*_compare.csv`: validation and test scores of
  checkpoints (compare_checkpoints.py). `*_ppsweep.*`: post-processing grid search.
  `*_cveval.*`: cross-validation evaluation (evaluate_cv.py).
- Grids: [../sweeps/](../sweeps/), one `make_*_grid.py` (with the motivation in its
  docstring) and the generated `*_grid.tsv` per sweep.
- Hardware: Deucalion (EuroHPC), one NVIDIA A100 40 GB per run, about 9–10 s per epoch.

## Data and evaluation protocol

| Split | Chips | vchips | Use |
|---|---|---|---|
| training_data | 836 | 209 | training |
| validation_data | 180 | 45 | best-epoch selection, post-processing tuning |
| testing_data | 180 | 45 | final comparison only |

- Chips: 256 × 256 px Sentinel-2 (10 bands before + 10 after, 10 m), 4 overlapping
  chips per 4 × 4 km vchip. Classes after grouping: Background, Cuts (clear cuts and
  other cuts), Fires.
- **Cuts is rare.** testing_data has 46,931 Cuts pixels out of 11.66 M labelled pixels
  (0.4 %), against 573,948 Fires pixels. Cuts scores therefore vary a lot with the
  seed and the chips used, and a few vchips decide much of the test score.
- **Spatial overlap between the splits.** Linking vchips less than 4 km apart in x and
  in y (see sweeps/make_cv_folds.py), 124 of the 180 test chips lie in a group that also
  contains training or validation chips (different dates or neighbouring events).
  Test scores may therefore be optimistic for all models alike. The cross-validation
  folds (Experiment 5) are spatially grouped.
- Metrics: pixel-wise precision, recall, F1 and F0.5 per class, from the confusion
  matrix of all chips together, ignoring nodata. The selection score is **Cuts F0.5**
  (precision weighted more than recall). Fires F1 is checked so that it stays at about
  0.93–0.96.
- Class decision and post-processing: the most probable class. Cuts with P ≤ 0.8 and
  Fires with P ≤ 0.8 revert to Background. Then a morphological closing (radius 1) and
  removal of patches smaller than 100 px. These settings come from Experiment 0. All
  comparison tables below re-score every checkpoint with them (`tuned` rows of the
  compare files), so the tables are comparable across experiments.
- Training: SGD (momentum 0.9, weight decay 5e-4), LR 0.01 → 1e-4 cosine, batch 16,
  random flips and 90° rotations, ImageNet-pretrained encoder (first convolution
  adapted to 20 channels), loss = 0.5 × weighted cross-entropy + 0.5 × per-class
  Tversky. Default loss: Cuts Tversky α/β = 0.8/0.2, Fires 0.5/0.5, class weights
  1/4/2. The best epoch maximises validation Cuts F0.5.

## Reference: the current model

`checkpoints_effb2/best_model.pth`, sha256 `ffb49baf89e8`, saved 2026-12-01.
U-Net / EfficientNet-B2 (10.1 M parameters, 39 MB), default loss. It was trained in
several resumed rounds before per-run logging existed, so its exact training recipe
is not recorded.
Test (results/20261201_163241_job2285623_test.json, old post-processing): Cuts
P/R/F1 0.670 / 0.618 / 0.643, Fires F1 0.934.

| Post-processing | Val Cuts F0.5 | Test Cuts F0.5 | Test Cuts P | Test Cuts R | Test Cuts F1 | Test Fires F1 |
|---|---|---|---|---|---|---|
| tuned (Exp. 0) | 0.777 | **0.690** | 0.721 | 0.588 | **0.648** | 0.935 |

## Experiment 0: post-processing tuning (2026-12-06)

- Question: which Cuts threshold, Cuts closing radius and minimum patch size give the
  best Cuts F0.5, without retraining?
- Design: sweep_postprocess.py on the current model, on validation_data (job 2300752).
  Grid: Cuts threshold {none, 0.5, 0.6, 0.7, 0.8, 0.9} × Cuts radius {0, 1, 2, 3} ×
  min size {0, 25, 50, 100} (96 combinations), with Fires F1 allowed to drop by at
  most 0.02. File: results/20261206_140641_job2300752_ppsweep.csv.
- Results (validation): old setting (none / 3 / 25) Cuts F0.5 0.704; top of the grid
  (0.9 / 0 / 100) 0.792; chosen (0.8 / 1 / 100) 0.777. Fires F1 unchanged (0.960).
- Decision: Cuts threshold 0.8, radius 1, min size 100 (commit 9a63ca7). This was a
  slightly less aggressive choice than the top of the grid. On test, Cuts precision
  went from 0.670 to 0.721 and recall from 0.618 to 0.588.

## Experiment 1: loss function (2026-12-06)

- Question: do other Cuts terms of the loss improve Cuts F0.5?
- Design (sweeps/make_loss_grid.py, loss_grid.tsv, array job 2300871): Cuts Tversky
  α/β ∈ {0.8/0.2, 0.6/0.4, 0.5/0.5, 0.4/0.6} × Cuts CE weight ∈ {4, 2, 1.5}, CE
  fraction 0.5, seeds 42 and 43 (24 runs). Early stopping (patience 25) from epoch 100,
  150 epochs at most. At training time the best epoch was chosen with the old
  post-processing.
- A first attempt (job 2300856, 5 runs, results/archive_sweep_2300856_early_stop/)
  stopped at epochs 22–56, while the learning rate was still high. That led to
  `EARLY_STOP_START = 100` (commit 1c6788e).
- Results (best checkpoint, mean ± sd over 2 seeds, tuned post-processing):

| Configuration | n | best epoch | Val Cuts F0.5 | Test Cuts F0.5 | Test Cuts P | Test Cuts R | Test Cuts F1 | Test Fires F1 | Test Cuts F0.5 (last ckpt) |
|---|---|---|---|---|---|---|---|---|---|
| tv0.8-0.2_cw1.5 | 2 | 37–49 of 100 | 0.596 ± 0.150 | 0.696 ± 0.007 | 0.839 ± 0.052 | 0.417 ± 0.039 | 0.556 ± 0.023 | 0.929 ± 0.000 | 0.591 ± 0.020 |
| tv0.5-0.5_cw2 | 2 | 49–67 of 100 | 0.756 ± 0.016 | 0.689 ± 0.012 | 0.839 ± 0.032 | 0.402 ± 0.009 | 0.544 ± 0.002 | 0.930 ± 0.008 | 0.649 ± 0.027 |
| tv0.5-0.5_cw1.5 | 2 | 49–49 of 100 | 0.738 ± 0.002 | 0.689 ± 0.014 | 0.877 ± 0.020 | 0.371 ± 0.006 | 0.521 ± 0.010 | 0.922 ± 0.003 | 0.623 ± 0.074 |
| tv0.8-0.2_cw2 | 2 | 37–61 of 100 | 0.613 ± 0.160 | 0.684 ± 0.015 | 0.846 ± 0.051 | 0.390 ± 0.019 | 0.533 ± 0.008 | 0.899 ± 0.043 | 0.607 ± 0.020 |
| tv0.6-0.4_cw1.5 | 2 | 40–49 of 100 | 0.737 ± 0.012 | 0.683 ± 0.004 | 0.865 ± 0.018 | 0.371 ± 0.019 | 0.519 ± 0.015 | 0.926 ± 0.002 | 0.618 ± 0.033 |
| tv0.6-0.4_cw2 | 2 | 40–49 of 100 | 0.726 ± 0.026 | 0.682 ± 0.031 | 0.875 ± 0.027 | 0.367 ± 0.063 | 0.515 ± 0.058 | 0.929 ± 0.005 | 0.637 ± 0.012 |
| tv0.8-0.2_cw4 (default) | 2 | 30–40 of 100 | 0.726 ± 0.026 | 0.671 ± 0.006 | 0.822 ± 0.022 | 0.388 ± 0.029 | 0.527 ± 0.022 | 0.915 ± 0.018 | 0.612 ± 0.043 |
| tv0.4-0.6_cw1.5 | 2 | 49–67 of 100 | 0.689 ± 0.072 | 0.646 ± 0.024 | 0.886 ± 0.086 | 0.320 ± 0.073 | 0.465 ± 0.067 | 0.930 ± 0.007 | 0.625 ± 0.060 |
| tv0.6-0.4_cw4 | 2 | 40–49 of 100 | 0.709 ± 0.029 | 0.632 ± 0.044 | 0.875 ± 0.027 | 0.304 ± 0.063 | 0.449 ± 0.066 | 0.927 ± 0.002 | 0.618 ± 0.036 |
| tv0.4-0.6_cw2 | 2 | 49–67 of 100 | 0.694 ± 0.085 | 0.632 ± 0.082 | 0.886 ± 0.091 | 0.322 ± 0.141 | 0.459 ± 0.139 | 0.930 ± 0.008 | 0.656 ± 0.043 |
| tv0.5-0.5_cw4 | 2 | 40–49 of 100 | 0.721 ± 0.035 | 0.626 ± 0.015 | 0.879 ± 0.056 | 0.291 ± 0.008 | 0.437 ± 0.002 | 0.926 ± 0.002 | 0.633 ± 0.035 |
| tv0.4-0.6_cw4 | 2 | 54–98 of 123 | 0.728 ± 0.065 | 0.558 ± 0.074 | 0.841 ± 0.074 | 0.253 ± 0.096 | 0.382 ± 0.106 | 0.932 ± 0.010 | 0.683 ± 0.051 |

- Conclusion: no loss setting beat the current model on test, and the differences
  were within the seed-to-seed spread. Ranked by the validation score used during
  training, the tv0.4-0.6 settings came first (0.770); on test they came last. Every
  best checkpoint had high precision and low recall (0.25–0.42) compared with the
  current model (0.59).

## Experiment 2: weight averaging (EMA) and radiometric augmentation (2026-12-07)

- Question: does a moving average of the weights (to steady the noisy validation
  score) or radiometric augmentation (gain, per-band gain, offset and noise, separately
  for the before and after images) help?
- Design (sweeps/make_aug_grid.py, aug_grid.tsv, array job 2305660): the two best
  losses of Exp. 1 (tv0.4-0.6 and tv0.5-0.5, CE weight 2) × {EMA 0.998, EMA 0.998 +
  augmentation {gain 0.1, band_gain 0.03, offset 0.01, noise 0.005, p 0.8}}, seeds
  42 and 43, all 150 epochs (8 runs).
- Results: see the table below. The best checkpoints collapse on Fires (Fires F1
  0.70–0.76 on test, as low as 0.37 on validation). The last checkpoints are normal
  (test Cuts F0.5 0.65–0.67, Fires F1 ≈ 0.93).

| Configuration | n | best epoch | Val Cuts F0.5 | Test Cuts F0.5 | Test Cuts P | Test Cuts R | Test Cuts F1 | Test Fires F1 | Test Cuts F0.5 (last ckpt) |
|---|---|---|---|---|---|---|---|---|---|
| tv0.5-0.5_cw2_ema | 2 | 54–57 of 150 | 0.647 ± 0.137 | 0.651 ± 0.042 | 0.878 ± 0.006 | 0.323 ± 0.054 | 0.470 ± 0.057 | 0.702 ± 0.165 | 0.670 ± 0.006 |
| tv0.4-0.6_cw2_ema_aug | 2 | 57–58 of 150 | 0.361 ± 0.510 | 0.333 ± 0.470 | 0.430 ± 0.608 | 0.174 ± 0.247 | 0.248 ± 0.351 | 0.725 ± 0.124 | 0.658 ± 0.028 |
| tv0.5-0.5_cw2_ema_aug | 2 | 57–58 of 150 | 0.361 ± 0.510 | 0.330 ± 0.466 | 0.428 ± 0.606 | 0.172 ± 0.243 | 0.245 ± 0.346 | 0.735 ± 0.129 | 0.652 ± 0.036 |
| tv0.4-0.6_cw2_ema | 2 | 56–57 of 150 | 0.373 ± 0.528 | 0.295 ± 0.417 | 0.437 ± 0.618 | 0.128 ± 0.181 | 0.198 ± 0.280 | 0.755 ± 0.134 | 0.673 ± 0.028 |

- Conclusion: inconclusive. Because the best epoch was chosen on Cuts alone, epochs
  with poor Fires were accepted. This led to the minimum Fires F1 of 0.9 for an
  eligible epoch in all later sweeps. The EMA implementation also needs checking
  before it is used again. Augmentation showed no gain at the last checkpoint.

## Experiment 3: architecture (2026-12-08)

- Question: does a larger encoder, decoder attention or U-Net++ improve Cuts?
- Design (sweeps/make_arch_grid.py, arch_grid.tsv, array job 2310225): U-Net with
  EfficientNet-B2 / B2 + scSE attention / B3 / B4, and U-Net++ with B2. Default loss,
  150 epochs without early stopping, best epoch only if validation Fires F1 ≥ 0.9,
  seeds 42–44 (15 runs). Every candidate fits the 5 GB CPU deployment limit (peak
  1.2–1.6 GB at batch 16).

| Configuration | params | n | best epoch | Val Cuts F0.5 | Test Cuts F0.5 | Test Cuts P | Test Cuts R | Test Cuts F1 | Test Fires F1 | Test Cuts F0.5 (last ckpt) |
|---|---|---|---|---|---|---|---|---|---|---|
| unetpp_b2 | 10.4 M | 3 | 18–71 of 150 | 0.723 ± 0.005 | 0.690 ± 0.010 | 0.769 ± 0.017 | 0.489 ± 0.012 | 0.598 ± 0.008 | 0.925 ± 0.010 | 0.651 ± 0.014 |
| unet_b2_scse | 10.1 M | 3 | 39–81 of 150 | 0.707 ± 0.033 | 0.688 ± 0.010 | 0.776 ± 0.012 | 0.473 ± 0.010 | 0.588 ± 0.009 | 0.926 ± 0.009 | 0.665 ± 0.007 |
| unet_b4 | 20.2 M | 3 | 47–102 of 150 | 0.738 ± 0.019 | 0.684 ± 0.018 | 0.809 ± 0.074 | 0.434 ± 0.074 | 0.560 ± 0.043 | 0.933 ± 0.004 | 0.643 ± 0.002 |
| unet_b3 | 13.2 M | 3 | 58–74 of 150 | 0.739 ± 0.010 | 0.684 ± 0.028 | 0.832 ± 0.023 | 0.403 ± 0.052 | 0.541 ± 0.045 | 0.923 ± 0.020 | 0.622 ± 0.041 |
| unet_b2 (baseline) | 10.1 M | 3 | 34–109 of 150 | 0.718 ± 0.027 | 0.656 ± 0.059 | 0.795 ± 0.074 | 0.387 ± 0.040 | 0.520 ± 0.049 | 0.929 ± 0.007 | 0.628 ± 0.007 |

- Conclusion: every architecture was slightly above the B2 baseline (0.684–0.690 vs
  0.656), but none beat the current model (0.690, F1 0.648). The gaps are about one
  seed standard deviation. This sweep used the default loss (tv0.8-0.2, cw4).

## Experiment 4: longer training (2026-12-08)

- Question: do 300 epochs (cosine schedule over the whole run) close the gap to the
  current model, which was trained in several rounds?
- Design (sweeps/make_long_grid.py, long_grid.tsv, array job 2310445): U-Net B2,
  B2 + scSE and B4, 300 epochs, otherwise as in Exp. 3 (9 runs).

| Configuration | n | best epoch | Val Cuts F0.5 | Test Cuts F0.5 | Test Cuts P | Test Cuts R | Test Cuts F1 | Test Fires F1 | Test Cuts F0.5 (last ckpt) |
|---|---|---|---|---|---|---|---|---|---|
| long_unet_b4 | 3 | 84–185 of 300 | 0.772 ± 0.004 | 0.694 ± 0.023 | 0.785 ± 0.074 | 0.486 ± 0.066 | 0.595 ± 0.025 | 0.938 ± 0.001 | 0.684 ± 0.021 |
| long_unet_b2_scse | 3 | 76–231 of 300 | 0.749 ± 0.023 | 0.681 ± 0.016 | 0.773 ± 0.048 | 0.471 ± 0.071 | 0.582 ± 0.044 | 0.934 ± 0.010 | 0.668 ± 0.017 |
| long_unet_b2 | 3 | 137–200 of 300 | 0.768 ± 0.014 | 0.662 ± 0.022 | 0.752 ± 0.031 | 0.448 ± 0.030 | 0.561 ± 0.024 | 0.927 ± 0.004 | 0.649 ± 0.023 |

- Conclusion: the validation scores rose (B2 0.718 → 0.768), but the test scores
  barely changed (B2 0.656 → 0.662, B4 0.684 → 0.694). B4 at 300 epochs ties the
  current model on F0.5 but has a lower F1 (0.595 vs 0.648). Its last checkpoint is
  nearly as good as its best one (0.684), so the best epoch chosen on 180 validation
  chips adds little.

## Summary of Experiments 0–4 (2026-12-09)

1. No configuration beat the current model on test. The differences between losses
   and architectures are of the order of the seed-to-seed spread (sd 0.01–0.08).
2. The validation ranking does not carry over to test. With 180 validation chips
   (about 20 k Cuts pixels), choosing the best epoch favours high-precision,
   low-recall epochs that do not generalise.
3. More epochs mostly raise the validation score, not the test score.
4. The next step should therefore make the evaluation more reliable (cross-validation,
   more seeds) and reduce variance (ensembles), not run more single-split sweeps.

## Experiment 5: cross-validation and ensembles (planned 2026-12-09)

- Question: which configuration is best when judged on all 1,016 pooled
  training + validation chips rather than 180? How many epochs should be used? Does an
  ensemble of the fold models beat single models on test?
- Folds (sweeps/make_cv_folds.py → sweeps/cv_folds.json, sha256 `49dd6e82df32`): 5
  folds of the pooled chips. Groups are spatially linked: vchips less than 4 km apart
  in x and y are linked (104 groups), and each group goes whole into one fold. The
  assignment is greedy and balanced on chips, Cuts pixels, Fires pixels and chips with
  Cuts / Fires. Fold sizes are 200–204 chips; Cuts pixel shares 0.17–0.26 and Fires
  pixel shares 0.18–0.22. testing_data is untouched.
- Grid (sweeps/make_cv_grid.py, cv_grid.tsv): 7 configurations × 5 folds × 3 seeds
  = 105 runs, all from ImageNet weights, no early stopping, Fires F1 ≥ 0.9 for the
  best epoch, all settings written out in full:

| Configuration | Changes from the current recipe (U-Net B2, tv0.8-0.2, cw 1/4/2, 150 epochs) |
|---|---|
| unet_b2 | none (baseline) |
| unet_b2_e300 | 300 epochs |
| unet_b2_tv55cw2 | Cuts Tversky 0.5/0.5, Cuts CE weight 2 |
| unet_b2_scse | scSE decoder attention |
| unet_b4 | EfficientNet-B4 encoder |
| unet_b4_e300 | EfficientNet-B4, 300 epochs |
| unetpp_b2 | U-Net++ decoder |

- Evaluation (evaluate_cv.py, per configuration and for the best and last checkpoints):
  - out-of-fold Cuts F0.5 over all 1,016 chips. This is unbiased for the last
    checkpoint and optimistic for the best one;
  - the mean validation curve over folds and seeds, which gives the number of epochs;
  - test scores of single models, of the 5-fold ensemble per seed (mean softmax) and
    of the 15-model ensemble;
  - the current model as the reference.
- Status (2026-12-09): the fold datasets were tested locally. On Deucalion three jobs
  are queued, each depending on the previous one: the gate test 2312602 (short CV runs
  and evaluate_cv.py in code_test/data_test, fails on any error), then the sweep array
  2312620 (105 tasks, at most 10 at a time; it only starts if the test passes), then
  evaluate_cv 2312621. The GPU nodes have been drained since 2026-12-08 for an NVIDIA
  security fix, and a maintenance reservation starts 2026-12-21 08:00. Production code
  backup: code_backup_20261209.tar.gz.
- Results: _to be added._
