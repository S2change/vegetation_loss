# scripts/

## Deep-learning change detection (vegetation loss: Cuts, Fires)

| Folder | Purpose |
|---|---|
| [vchips/](vchips/) | Training data: from the reference data and the Sentinel-2 HDF5 time series, create visual chips (vchips) and cut them into the 256×256 before/after/label chips of `training_data/`, `validation_data/` and `testing_data/` (`vchips_to_chips.py`). |
| [deep_classification_training/](deep_classification_training/) | Training, testing, hyper-parameter sweeps and post-processing tuning of the U-Net models (EfficientNet encoders, `segmentation_models_pytorch`), on Deucalion. The model architecture is a setting, so other encoders/decoders are trained from this same folder. |
| [bacdm/](bacdm/) | Training and testing of the BACDM (Swin-YNet) model. |
| [cpca070342024_shared/predict_pipeline/](cpca070342024_shared/predict_pipeline/) | Deployment: country-wide prediction on the cluster (compositing, shifted chips, voting, polygons, tile merge). Each trained model is plugged in as a package under `models/` (`enet_16bit`, `enet_8bit`, `bacdm`). |

## Data and reference sets

| Folder | Purpose |
|---|---|
| [data_acquisition/](data_acquisition/) | Download Sentinel-2 data from Google Earth Engine. |
| [ref_datasets/](ref_datasets/) | Processing of the reference data sets (BDR, BDR expanded). |
| [data_exploration/](data_exploration/) | Exploration of chips, labels and predictions (e.g. `compare_chips_labels_predictions_and_sort.py`). |
| [qgis/](qgis/) | QGIS helper scripts to display chips, labels and predictions. |

## PyCCD (time-series break detection)

| Folder | Purpose |
|---|---|
| [pyccd/](pyccd/) | PyCCD processing of the Sentinel-2 HDF5 files. |
| [validation/](validation/) | Accuracy assessment of the PyCCD maps. |
| [visualisations/](visualisations/) | Rasters, polygons and plots from PyCCD results. |
| [utils/](utils/) | Helpers for PyCCD results and chip creation. |
| [chips/](chips/) | Chips around PyCCD break dates. |

`AAA_Configs.py` holds paths and settings read by `chips/split_tifs.py` and
`data_exploration/compare_chips_labels_predictions_and_sort.py`.

## Archive

[archive/](archive/) keeps code that is no longer used: earlier versions and
experiments (e.g. `efficientnet_b2_to_uint8`, `efficientnet_b2_2classes`,
`efficientNet_b2_predict_at_cluster`, `bacdm_predict`), and side projects
(`graphs`, `Satellite_Embedding_V1`, `training_classifiers`).
