#!/bin/bash
# Slurm job for training the EfficientNet-B2 U-Net on Deucalion (EuroHPC dev-access GPU allocation).
# The CPCA account (f202410004cpcaa1g) had MaxJobs=0 as of Dec 2026, so jobs on it never start.
# Submit from the code folder:  sbatch train.sbatch
# For a quick test, use: sbatch --partition=dev-a100-40 --time=00:30:00 train.sbatch
#
# Time limit: 3 minutes before it, Slurm sends USR1 and the job puts itself back in
# the queue (scontrol requeue); when it starts again, train.py continues from the last
# completed epoch (checkpoints_effb2/resume_state.pth). Only the epoch in progress is lost.
# If requeueing is refused, the job just times out: submit it again to continue.
#SBATCH --job-name=effb2
#SBATCH --account=eehpc-dev-2025d03-088g
#SBATCH --partition=normal-a100-40
#SBATCH --gpus=1
#SBATCH --cpus-per-task=8
#SBATCH --time=01:00:00
#SBATCH --output=%x-%j.out
#SBATCH --open-mode=append
#SBATCH --requeue
#SBATCH --signal=B:USR1@180

# Self-contained venv (PyTorch 2.7.1 + CUDA 12.6 wheels) kept in the project folder,
# because the home folder has a 25,000-file quota.
module load Python/3.12.3-GCCcore-13.3.0
source /projects/EEHPC-DEV-2025D03-088/manuelcampagnolo/venvs/effb2/bin/activate

export EFFB2_WORKDIR=/projects/EEHPC-DEV-2025D03-088/manuelcampagnolo/effb2/data
cd /projects/EEHPC-DEV-2025D03-088/manuelcampagnolo/effb2/code

# Compute nodes have no internet: the ImageNet weights come from a cache in the project
# folder, filled once on a login node with
#   HF_HOME=$CACHE/huggingface python -c "from model import build_model; build_model('imagenet')"
CACHE=/projects/EEHPC-DEV-2025D03-088/manuelcampagnolo/cache
export HF_HOME=$CACHE/huggingface TORCH_HOME=$CACHE/torch HF_HUB_OFFLINE=1

# Requeue only if at least one epoch was completed since this start, so a run that
# cannot train (e.g. a missing file) fails instead of requeueing for ever.
PROGRESS=$EFFB2_WORKDIR/checkpoints_effb2/epochs_done.txt
START=$(date +%s)
requeue() {
    local done_now
    done_now=$(cat "$PROGRESS" 2>/dev/null || echo 0)
    if [ "$done_now" = finished ]; then
        echo "$(date '+%F %T')  time limit near but training has finished: not requeueing"
    elif [ "$(stat -c %Y "$PROGRESS" 2>/dev/null || echo 0)" -gt "$START" ]; then   # written since the start
        echo "$(date '+%F %T')  time limit near after epoch $done_now: requeueing job ${SLURM_JOB_ID}"
        scontrol requeue "${SLURM_JOB_ID}"
    else
        echo "$(date '+%F %T')  time limit near but no epoch completed since the start: not requeueing" >&2
    fi
}
trap requeue USR1

echo "$(date '+%F %T')  start (restart count ${SLURM_RESTART_COUNT:-0})"
nvidia-smi
python train.py &   # in the background, so the trap can run while it trains
wait $!
