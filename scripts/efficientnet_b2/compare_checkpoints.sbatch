#!/bin/bash
# Slurm job: compare_checkpoints.py, scores the current model and every named run's
# best/last checkpoint on validation_data and testing_data.
# Submit from the code folder:  sbatch compare_checkpoints.sbatch
#SBATCH --job-name=effb2-compare
#SBATCH --account=eehpc-dev-2025d03-088g
#SBATCH --partition=normal-a100-40
#SBATCH --gpus=1
#SBATCH --cpus-per-task=8
#SBATCH --time=01:00:00
#SBATCH --output=%x-%j.out

module load Python/3.12.3-GCCcore-13.3.0
source /projects/EEHPC-DEV-2025D03-088/manuelcampagnolo/venvs/effb2/bin/activate

export EFFB2_WORKDIR=/projects/EEHPC-DEV-2025D03-088/manuelcampagnolo/effb2/data
cd /projects/EEHPC-DEV-2025D03-088/manuelcampagnolo/effb2/code

python compare_checkpoints.py "$@"
