#!/bin/bash
# Slurm job for training the EfficientNet-B2 U-Net on Deucalion (EuroHPC dev-access GPU allocation).
# The CPCA account (f202410004cpcaa1g) had MaxJobs=0 as of Dec 2026, so jobs on it never start.
# Submit from the code folder:  sbatch train.sbatch
# For a quick test, use: sbatch --partition=dev-a100-40 --time=00:30:00 train.sbatch
#SBATCH --job-name=effb2
#SBATCH --account=eehpc-dev-2025d03-088g
#SBATCH --partition=normal-a100-40
#SBATCH --gpus=1
#SBATCH --cpus-per-task=8
#SBATCH --time=01:00:00
#SBATCH --output=%x-%j.out

# Self-contained venv (PyTorch 2.7.1 + CUDA 12.6 wheels) kept in the project folder,
# because the home folder has a 25,000-file quota.
module load Python/3.12.3-GCCcore-13.3.0
source /projects/EEHPC-DEV-2025D03-088/manuelcampagnolo/venvs/effb2/bin/activate

export EFFB2_WORKDIR=/projects/EEHPC-DEV-2025D03-088/manuelcampagnolo/effb2/data
cd /projects/EEHPC-DEV-2025D03-088/manuelcampagnolo/effb2/code

nvidia-smi
python train.py
