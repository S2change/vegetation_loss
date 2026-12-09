#!/bin/bash
# Slurm job: evaluate_cv.py, scores the cross-validation sweep (out-of-fold, single
# models and ensembles on testing_data). Submit from the code folder when the
# sweep has finished (it also works on a partial sweep):
#   sbatch evaluate_cv.sbatch
#   sbatch evaluate_cv.sbatch --configs "unet_b2*"
#SBATCH --job-name=effb2-cveval
#SBATCH --account=eehpc-dev-2025d03-088g
#SBATCH --partition=normal-a100-40
#SBATCH --gpus=1
#SBATCH --cpus-per-task=8
#SBATCH --time=04:00:00
#SBATCH --output=%x-%j.out

module load Python/3.12.3-GCCcore-13.3.0
source /projects/EEHPC-DEV-2025D03-088/manuelcampagnolo/venvs/effb2/bin/activate

export EFFB2_WORKDIR=${EFFB2_WORKDIR:-/projects/EEHPC-DEV-2025D03-088/manuelcampagnolo/effb2/data}
cd "${SLURM_SUBMIT_DIR:-/projects/EEHPC-DEV-2025D03-088/manuelcampagnolo/effb2/code}"

python evaluate_cv.py "$@"
