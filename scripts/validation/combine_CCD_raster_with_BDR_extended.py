import geopandas as gpd
import rasterio
from rasterio import features
import numpy as np
import pandas as pd
import os

'''
This script combines the CCD raster with the BDR vector data by rasterizing the vector attributes and adding them as new bands to the existing raster. The output is a new GeoTIFF with the original CCD data plus the rasterized BDR attributes (Data_0, Data_1, Chg_type) as additional bands.

Steps:
1. Load the existing CCD raster and its metadata.
2. Load the BDR vector data and reproject it to match the raster's CRS.
3. Rasterize the BDR attributes (Data_0, Data_1, Chg_type) to create new raster bands.
4. Stack the new bands with the original raster data and save as a new GeoTIFF.

Inputs:
- 'output_raster_ccd_20180930_to_20211231.tif': The existing CCD raster file.
- 'BDR_expanded_v0.gpkg': The vector file containing the BDR data.

'''
# --- New Configuration Toggle ---
CREATE_DATAFRAME = True  # Set to False to save as GeoTIFF instead

raster_path = r"C:\Users\mlc\Downloads\TNE_raster_ccd_20_bands_20180930_to_20211231.tif"
vector_path = r"C:\Users\mlc\OneDrive - Universidade de Lisboa\Documents\investigacao-projectos-reviews-alunos-juris\projetos\DGT-S2CHANGE_2023\partilhado\ref__datasets\harmonized\BDR_expanded_v0.gpkg"
output_path = r"C:\Users\mlc\Downloads\updated_raster_strict_containment.tif"

VALUE_NO_CHANGE_IN_BDR=0 # we will use the value 0 to indicate no change in BDR, since the Chg_type categories start from 1. This way, we can easily identify pixels with no BDR change information in the rasterized band.
chg_map = {'fogo': 1, 'corte': 2, 'outro': 3} # 0 for Chg_type=NULL in BDR_Extended, which means no change in BDR, and then 1, 2, 3 for the three categories of change

def date_to_int(date_str):
    """Convert yyyy-mm-dd string to yyyymmdd integer."""
    if date_str is None or str(date_str).lower() in ['nan', 'none', '']:
        return -9999
    return int(str(date_str).replace('-', ''))

# 1. Load Raster Metadata
with rasterio.open(raster_path) as src:
    raster_meta = src.meta.copy()
    raster_data = src.read()
    out_transform = src.transform
    out_shape = (src.height, src.width)
    out_crs = src.crs
    existing_descriptions = src.descriptions

# 2. Load and Prepare Vector Data
gdf = gpd.read_file(vector_path)

# Reproject vector to match raster CRS (EPSG:32629)
gdf = gdf.to_crs(out_crs)

# 3. Apply Strict Containment Logic
# We shrink polygons by half the pixel size. 
# If a pixel center is inside this shrunk polygon, the whole pixel is inside the original.
res_x = abs(out_transform[0]) 
res_y = abs(out_transform[4])
# Use the smaller of the two if they differ, though usually they are the same (e.g., 10m)
buffer_dist = -(min(res_x, res_y) / 2)



gdf['strict_geom'] = gdf.geometry.buffer(buffer_dist)
# Remove polygons that are too small to contain a single pixel center after buffering
gdf = gdf[~gdf['strict_geom'].is_empty].copy()

# 4. Attribute Encoding: for the three attributes we want to rasterize, we convert them to integer codes. For dates, we convert to yyyymmdd integers. 
# For Chg_type, we map the categories to integers (e.g., 1 for 'fogo', 2 for 'corte', 3 for 'outro', and 0 for no change).
# Pixels that do not fall within any polygon will get the value -9999 in the rasterized bands, which we can set as the nodata value for those bands. 
# This way, we can easily identify pixels with no BDR change information.
gdf['data0_int'] = gdf['Data0'].apply(date_to_int)
gdf['data1_int'] = gdf['Data1'].apply(date_to_int)
gdf['chg_int'] = gdf['Chg_type'].map(chg_map).fillna(VALUE_NO_CHANGE_IN_BDR).astype(np.int32) # if there is no change in BDR, we set to 0

# 5. Rasterization Function
def rasterize_strictly(gdf, column, shape, transform):
    # Zip geometries and values for rasterio
    shapes = ((geom, val) for geom, val in zip(gdf['strict_geom'], gdf[column]))
    return features.rasterize(
        shapes=shapes,
        out_shape=shape,
        transform=transform,
        fill=-9999,
        all_touched=False, # Standard center-point rule on the SHRUNK geometry
        dtype='int32'
    )

# Create the three new bands
band_bdr_id = rasterize_strictly(gdf, 'Id', out_shape, out_transform)
band_data0 = rasterize_strictly(gdf, 'data0_int', out_shape, out_transform)
band_data1 = rasterize_strictly(gdf, 'data1_int', out_shape, out_transform)
band_chg   = rasterize_strictly(gdf, 'chg_int', out_shape, out_transform)

# 6. Final Processing Choice
new_names = ['bdr_id', 'Data_0_yyyymmdd', 'Data_1_yyyymmdd', 'Chg_type_code']
all_names = list(existing_descriptions) + new_names

if CREATE_DATAFRAME:
    print("➤ Extracting valid pixels to DataFrame...")
    
    # Identify valid pixels (where chg_int is NOT nodata)
    # band_chg is the 2D array created in step 5
    mask = (band_chg != -9999)
    
    # Create the DataFrame
    df_dict = {}
    
    # Add existing raster bands
    for i, name in enumerate(existing_descriptions):
        df_dict[name] = raster_data[i][mask]
        
    # Add the 3 new bands
    df_dict['bdr_id'] = band_bdr_id[mask]
    df_dict['Data_0_yyyymmdd'] = band_data0[mask]
    df_dict['Data_1_yyyymmdd'] = band_data1[mask]
    df_dict['Chg_type_code'] = band_chg[mask]
    
    results_df = pd.DataFrame(df_dict)
    
    # Optional: Save to CSV or keep in memory
    csv_output = output_path.replace('.tif', '.csv')
    results_df.to_csv(csv_output, index=False)
    print(f"✓ DataFrame created with {len(results_df):,} rows. and {len(results_df.columns)} columns")
    print(f"  - Columns: {', '.join(results_df.columns)}")
    print(f"✓ Saved to: {csv_output}")

else:
    # --- Original GeoTIFF Save Logic ---
    print("➤ Saving as GeoTIFF...")
    new_raster_data = np.concatenate([
        raster_data, 
        band_bdr_id[np.newaxis, ...], 
        band_data0[np.newaxis, ...], 
        band_data1[np.newaxis, ...], 
        band_chg[np.newaxis, ...]
    ], axis=0)

    raster_meta.update({
        'count': new_raster_data.shape[0],
        'dtype': 'int32',
        'nodata': -9999,
        'compress': 'lzw'
    })

    with rasterio.open(output_path, 'w', **raster_meta) as dst:
        dst.write(new_raster_data.astype(np.int32))
        for i, name in enumerate(all_names, 1):
            dst.set_band_description(i, name)
            
    print(f"✓ GeoTIFF saved to: {output_path}")