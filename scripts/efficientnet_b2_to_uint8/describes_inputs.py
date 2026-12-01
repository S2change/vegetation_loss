import rasterio, os
import configs as C
for folder in [C.TRAIN_PATH_A, C.TRAIN_PATH_B]:
    for f in sorted(os.listdir(folder)):
        if f.endswith('.tif'):
            path = os.path.join(folder, f)
            with rasterio.open(path) as src:
                n = src.count
            if n != 10:
                print(f"{n} bands: {path}")
