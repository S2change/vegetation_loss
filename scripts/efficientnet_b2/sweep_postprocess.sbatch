#!/bin/bash
# Slurm job: grid search of the Cuts/Fires thresholds, closing radius and minimum
# patch size with sweep_postprocess.py, on validation_data, for one trained model.
# Writes data/results/<time>_job<id>[_<run name>]_ppsweep.json and .csv.
# Submit from the code folder:
#   sbatch sweep_postprocess.sbatch                                   # checkpoints_effb2/best_model.pth
#   sbatch --export=ALL,EFFB2_RUN_NAME=tv0.5-0.5_cw2_ce0.5_s42 sweep_postprocess.sbatch   # a sweep run
# Extra arguments are passed to sweep_postprocess.py, e.g.
#   sbatch sweep_postprocess.sbatch --cuts-thresholds none,0.6,0.8 --min-sizes 25,100
#SBATCH --job-name=effb2-ppsweep
#SBATCH --account=eehpc-dev-2025d03-088g
#SBATCH --partition=dev-a100-40
#SBATCH --gpus=1
#SBATCH --cpus-per-task=16
#SBATCH --time=00:30:00
#SBATCH --output=%x-%j.out

module load Python/3.12.3-GCCcore-13.3.0
source /projects/EEHPC-DEV-2025D03-088/manuelcampagnolo/venvs/effb2/bin/activate

export EFFB2_WORKDIR=/projects/EEHPC-DEV-2025D03-088/manuelcampagnolo/effb2/data
cd /projects/EEHPC-DEV-2025D03-088/manuelcampagnolo/effb2/code

python sweep_postprocess.py "$@"
