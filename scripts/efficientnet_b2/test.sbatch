#!/bin/bash
# Slurm job: evaluate checkpoints_effb2/best_model.pth on testing_data with test.py.
# Writes predictions to testing_data/predictions (overwritten each run) and one
# results file per run to data/results/<YYYYmmdd_HHMMSS>_job<jobid>.json.
# Submit from the code folder:  sbatch test.sbatch
#SBATCH --job-name=effb2-test
#SBATCH --account=eehpc-dev-2025d03-088g
#SBATCH --partition=dev-a100-40
#SBATCH --gpus=1
#SBATCH --cpus-per-task=8
#SBATCH --time=00:15:00
#SBATCH --output=%x-%j.out

module load Python/3.12.3-GCCcore-13.3.0
source /projects/EEHPC-DEV-2025D03-088/manuelcampagnolo/venvs/effb2/bin/activate

export EFFB2_WORKDIR=/projects/EEHPC-DEV-2025D03-088/manuelcampagnolo/effb2/data
cd /projects/EEHPC-DEV-2025D03-088/manuelcampagnolo/effb2/code

python test.py
