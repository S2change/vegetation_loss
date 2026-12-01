import pandas as pd
from datetime import datetime, timedelta

'''
This script evaluates the accuracy of break detection by comparing the predicted breaks from the CCD raster with the actual change information from the BDR Extended dataset.
The script reads a CSV file that contains both the CCD predictions and the BDR attributes for each pixel. It then classifies each pixel into one of four categories: True Positive (TP), False Positive (FP), True Negative (TN), and False Negative (FN) based on the presence of a predicted break and the actual change information from BDR, as well as whether the predicted break date falls within a specified tolerance window around the actual change dates.
Finally, it calculates and prints various accuracy metrics such as sensitivity (recall), specificity, precision, overall accuracy, omission rate, and commission rate.
Inputs:
- A CSV file containing the combined CCD raster and BDR attributes for each pixel, with columns including 'is_break', 'last_tBreak', 'Data_0_yyyymmdd', 'Data_1_yyyymmdd', and 'Chg_type_code'.
Outputs:
- Printed confusion matrix totals (TP, FP, TN, FN) and accuracy metrics.
'''

# the input file is the output csv from combine_CCD_raster_with_BDR_extended.py
csv_path=r"C:\Users\mlc\Downloads\updated_raster_strict_containment.csv"
TOL_DAYS = 30 # Tolerance window in days for matching predicted break date with actual change dates from BDR    

# Helper function to convert YYYYMMDD int to datetime
def to_dt(x):
    try:
        s = str(int(x))
        if s == '0' or s == '-9999': return None
        return datetime.strptime(s, '%Y%m%d')
    except:
        return None

def evaluate_accuracy(csv_path, tol_days=TOL_DAYS):
    # 1. Load the data
    df = pd.read_csv(csv_path)
    print(f"✓ Loaded data with {len(df):,} rows and {len(df.columns)} columns.")
    print(f"  - Columns: {', '.join(df.columns)}")
        
    # 2. Convert the relevant columns to datetime objects
    df['dt_last_tBreak'] = df['last_tBreak'].apply(to_dt)
    df['dt_Data_0'] = df['Data_0_yyyymmdd'].apply(to_dt)
    df['dt_Data_1'] = df['Data_1_yyyymmdd'].apply(to_dt)

    # 3. Define the groups using logic
    # Tolerance window
    tol = timedelta(days=tol_days)

    # Conditions for TP
    # Note: We must check that dates exist (not None) before comparing
    in_window = (
        (df['dt_last_tBreak'].notna()) & 
        (df['dt_Data_0'].notna()) & 
        (df['dt_Data_1'].notna()) &
        (df['dt_last_tBreak'] >= (df['dt_Data_0'] - tol)) & 
        (df['dt_last_tBreak'] <= (df['dt_Data_1'] + tol))
    )

    # Define the 4 groups
    # TP: predicted break, actual change, and date matches
    tp_mask = (df['is_break'] == 1) & (df['Chg_type_code'] > 0) & in_window
    
    # FP: predicted break, but either no actual change or date mismatch
    fp_mask = (df['is_break'] == 1) & ~tp_mask
    
    # TN: no predicted break and no actual change
    tn_mask = (df['is_break'] == 0) & (df['Chg_type_code'] == 0)
    
    # FN: no predicted break but there was an actual change
    fn_mask = (df['is_break'] == 0) & (df['Chg_type_code'] > 0)

    # 4. Count the pixels
    TP = tp_mask.sum()
    FP = fp_mask.sum()
    TN = tn_mask.sum()
    FN = fn_mask.sum()

    # 5. Calculate Metrics
    # Add a small epsilon to denominators to avoid division by zero
    eps = 1e-9
    
    sensitivity = TP / (TP + FN + eps)  # Recall
    specificity = TN / (TN + FP + eps)
    precision = TP / (TP + FP + eps)
    accuracy = (TP + TN) / (TP + TN + FP + FN + eps)
    omission = FN / (TP + FN + eps)
    commission = FP / (TN + FP + eps)

    # Print Results
    print(f"--- Confusion Matrix Totals ---")
    print(f"TP: {TP} | FP: {FP}")
    print(f"FN: {FN} | TN: {TN}")
    print(f"\n--- Accuracy Metrics (tol={tol_days} days) ---")
    print(f"Sensitivity (Recall): {sensitivity:.4f}")
    print(f"Specificity:          {specificity:.4f}")
    print(f"Precision:            {precision:.4f}")
    print(f"Overall Accuracy:     {accuracy:.4f}")
    print(f"Omission Rate:        {omission:.4f}")
    print(f"Commission Rate:      {commission:.4f}")

    return {
        'TP': TP, 'FP': FP, 'TN': TN, 'FN': FN,
        'metrics': {
            'sensitivity': sensitivity, 'specificity': specificity,
            'precision': precision, 'accuracy': accuracy
        }
    }

# Run the function
def main():
    results = evaluate_accuracy(csv_path, tol_days=TOL_DAYS)
    print("Evaluation complete.")

main()