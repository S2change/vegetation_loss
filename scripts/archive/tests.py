import h5py

with h5py.File(r"C:\Users\mlc\Downloads\temp\test_tif_to_hdf5\T29TNE_6bands_20180630_20211231.h5", 'r') as hf:
    print(f"{'Field Name':<15} | {'Shape':<20} | {'Dtype':<10}")
    print("-" * 50)
    for key in hf.keys():
        dataset = hf[key]
        # .shape returns a tuple (e.g., (12, 6, 256, 256))
        print(f"{key:<15} | {str(dataset.shape):<20} | {str(dataset.dtype):<10}")