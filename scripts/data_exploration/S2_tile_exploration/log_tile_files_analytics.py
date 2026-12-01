import csv
from datetime import date

LOG_PATH = r"H:\outputs_ROI\hdf5\T29SND\T29SND_log.csv"
PLOT = True

with open(LOG_PATH, newline='', encoding='utf-8') as f:
    rows = list(csv.DictReader(f))

stored = [r for r in rows if r['stored_in_hdf5'] == '1']
unique_keys = {r['S2_filename'] for r in stored}

print(f"Total rows        : {len(rows)}")
print(f"Stored rows       : {len(stored)}")
print(f"Unique S2_filename: {len(unique_keys)}")

# Extract and sort unique dates from stored S2_filename values
def parse_date(key):
    # key like 'S2_MSIL2A_20150708_T29SND'
    parts = key.split('_')
    datestr = next(p for p in parts if len(p) == 8 and p.isdigit())
    return date(int(datestr[:4]), int(datestr[4:6]), int(datestr[6:]))

dates = sorted({parse_date(k) for k in unique_keys})
gaps = [(dates[i] - dates[i - 1]).days for i in range(1, len(dates))]

print(f"\nGap statistics (days between consecutive stored dates):")
print(f"  N gaps : {len(gaps)}")
print(f"  Min    : {min(gaps)}")
print(f"  Max    : {max(gaps)}")
print(f"  Mean   : {sum(gaps)/len(gaps):.1f}")
print(f"  Median : {sorted(gaps)[len(gaps)//2]}")
print(f"  Gap ≤3d: {sum(g <= 3 for g in gaps) / len(gaps) * 100:.1f}%")

if PLOT:
    import numpy as np
    import matplotlib.pyplot as plt
    log_bins = np.logspace(np.log10(max(min(gaps), 1)), np.log10(max(gaps) + 1), 50)
    plt.figure(figsize=(10, 4))
    plt.hist(gaps, bins=log_bins, edgecolor='black', linewidth=0.5)
    plt.xscale('log')
    x_ticks = [1, 2, 3,  5,  7, 10, 20, 40, 80]
    plt.xticks(x_ticks, labels=[str(v) for v in x_ticks], fontsize=15)
    plt.yticks(fontsize=15)
    plt.xlabel("Gap (days)", fontsize=15)
    plt.ylabel("Count", fontsize=15)
    plt.title("Distribution of gaps between consecutive stored S2 dates (T29SND)")
    mean_gap   = sum(gaps) / len(gaps)
    median_gap = sorted(gaps)[len(gaps) // 2]
    plt.text(0.98, 0.5,
             f"Mean:   {mean_gap:.1f} d\nMedian: {median_gap} d",
             transform=plt.gca().transAxes,
             ha='right', va='center', fontsize=13,
             bbox=dict(boxstyle='round', facecolor='white', alpha=0.7))
    SAVE_PATH = r"C:\Users\mlc\OneDrive - Universidade de Lisboa\Documents\investigacao-projectos-reviews-alunos-juris\projetos\DGT-S2CHANGE_2023\partilhado\reunioes\reuniao_DGT_diretora_24_jul_2026\hist_gaps_t29snd.png"
    plt.tight_layout()
    plt.savefig(SAVE_PATH, dpi=150, bbox_inches='tight')
    plt.show()
