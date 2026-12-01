import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from sklearn.ensemble import RandomForestClassifier
from sklearn.model_selection import GroupShuffleSplit
from sklearn.metrics import classification_report, confusion_matrix, accuracy_score
from xgboost import XGBClassifier
import shap
import matplotlib.pyplot as plt

# the input file is the output csv from combine_CCD_raster_with_BDR_extended.py
csv_path=r"C:\Users\mlc\Downloads\updated_raster_strict_containment.csv"

# --- Constants for Consistency ---
VALUE_NO_CHANGE_IN_BDR = 0 
chg_map = {'fogo': 1, 'corte': 2, 'outro': 3}

def train_tp_tn_classifier(csv_path, tol_days=30):
    # 1. Load data
    df = pd.read_csv(csv_path)
    
    # 2. Date Processing Helper
    def to_dt(x):
        try:
            s = str(int(x))
            if s in ['0', '-9999']: return None
            return datetime.strptime(s, '%Y%m%d')
        except: return None

    tol = timedelta(days=tol_days)
    df['dt_last_tBreak'] = df['last_tBreak'].apply(to_dt)
    df['dt_Data_0'] = df['Data_0_yyyymmdd'].apply(to_dt)
    df['dt_Data_1'] = df['Data_1_yyyymmdd'].apply(to_dt)

    # 3. Filter for TP and TN
    in_window = (
        (df['dt_last_tBreak'].notna()) & (df['dt_Data_0'].notna()) & (df['dt_Data_1'].notna()) &
        (df['dt_last_tBreak'] >= (df['dt_Data_0'] - tol)) & 
        (df['dt_last_tBreak'] <= (df['dt_Data_1'] + tol))
    )

    # TP: Both models agree on change and timing
    is_tp = (df['is_break'] == 1) & (df['Chg_type_code'] > 0) & in_window
    # TN: Both models agree on stability
    is_tn = (df['is_break'] == 0) & (df['Chg_type_code'] == VALUE_NO_CHANGE_IN_BDR)
    
    df_filtered = df[is_tp | is_tn].copy()
    
    # 4. Features and Target
    features = [
        'greenEnd', 'greenEnd2', 'redEnd', 'redEnd2', 'nirEnd', 'nirEnd2', 'swir2End', 'swir2End2',
        'greenStart', 'greenStart2', 'redStart', 'redStart2', 'nirStart', 'nirStart2', 'swir2Start', 'swir2Start2'
    ]
    X = df_filtered[features].fillna(-9999)
    print(X.describe())
    y = df_filtered['Chg_type_code']
    groups = df_filtered['bdr_id']

    # 5. Grouped Split (Leakage Prevention)
    gss = GroupShuffleSplit(n_splits=1, test_size=0.2, random_state=42)
    train_idx, test_idx = next(gss.split(X, y, groups))

    X_train, X_test = X.iloc[train_idx], X.iloc[test_idx]
    y_train, y_test = y.iloc[train_idx], y.iloc[test_idx]

    # 6. Train Random Forest
    rf = RandomForestClassifier(n_estimators=100, class_weight='balanced', random_state=42, n_jobs=-1)
    # For XGBoost:
    rf = XGBClassifier(
        n_estimators=100, 
        learning_rate=0.1, 
        objective='multi:softprob', 
        random_state=42, 
        n_jobs=-1,
        use_label_encoder=False,
        eval_metric='mlogloss'
    )
    rf.fit(X_train, y_train)

    # 7. Dynamic Label Mapping for Evaluation
    # Create a reverse map: {0: 'No Change', 1: 'fogo', 2: 'corte', 3: 'outro'}
    reverse_chg_map = {v: k for k, v in chg_map.items()}
    reverse_chg_map[VALUE_NO_CHANGE_IN_BDR] = "No Change"
    
    # Get sorted list of unique classes present in the test set
    unique_classes = sorted(y_test.unique())
    target_names = [reverse_chg_map[c] for c in unique_classes]

    # 8. Evaluation
    y_pred = rf.predict(X_test)
    
    print("\n" + "="*40)
    print("RANDOM FOREST CLASSIFICATION RESULTS")
    print("="*40)
    print(f"Overall Accuracy: {accuracy_score(y_test, y_pred):.4f}")
    print("\nDetailed Classification Report:")
    print(classification_report(y_test, y_pred, target_names=target_names))

    return rf, X_test, target_names


def explain_all_features_shap(model, X_test, target_names):
    # 1. Initialize Explainer
    explainer = shap.TreeExplainer(model)
    
    # Use a sample for speed if dataset is huge, but keep enough for statistical power
    X_sample = X_test.sample(min(2000, len(X_test)))
    shap_values = explainer.shap_values(X_sample)

    # 2. Global Summary Plot (All Classes)
    # We increase 'max_display' to 20 to ensure all 16 features are shown
    plt.figure(figsize=(12, 10))
    shap.summary_plot(
        shap_values, 
        X_sample, 
        feature_names=X_test.columns, 
        class_names=target_names, 
        max_display=20,  # Forces display of all features
        plot_type="bar",
        show=False
    )
    plt.title("Importance Across All Spectral Bands")
    plt.tight_layout()
    plt.show()

    # 3. Detailed Beeswarm for a specific class (e.g., 'fogo' or 'corte')
    # This helps see IF high or low values of a band cause the prediction
    for i, class_label in enumerate(target_names):
        plt.figure(figsize=(12, 10))
        shap.summary_plot(
            shap_values[i], 
            X_sample, 
            max_display=20, 
            show=False
        )
        plt.title(f"Feature Impact Analysis: {class_label}")
        plt.tight_layout()
        plt.show()


def main():
    model, X_test, target_names = train_tp_tn_classifier(csv_path)
    explain_all_features_shap(model, X_test, target_names)

if __name__ == "__main__":
    main()

