#!/bin/bash
# Copy the results files (train / test / compare / ppsweep / cveval, all small) from
# Deucalion into experiments/results/, so the record of every run outlives the
# Deucalion project. Checkpoints are not copied. Run from anywhere:
#   bash experiments/fetch_results.sh
set -e
HERE="$(cd "$(dirname "$0")" && pwd)"
mkdir -p "$HERE/results"
scp -q -o BatchMode=yes \
    "deucalion:/projects/EEHPC-DEV-2025D03-088/manuelcampagnolo/effb2/data/results/*" \
    "$HERE/results/"
ls "$HERE/results" | wc -l
