#!/bin/bash
# Slurm job array: one train.py run per line of a grid file (default sweeps/loss_grid.tsv,
# written by sweeps/make_loss_grid.py). Line k is run by array task k:
#   <run name> <TAB> <JSON overrides for configs.py>
# Each run gets its own checkpoints_effb2/<run name>/ folder and results file
# data/results/<time>_job<id>_<run name>_train.json, and starts from ImageNet weights.
#
# Submit from the code folder, matching the array range to the number of lines
# (%4 = at most 4 runs at a time):
#   sbatch --array=1-24%4 train_array.sbatch
#   sbatch --array=1-24%4 --export=ALL,GRID=sweeps/other_grid.tsv train_array.sbatch
#
# Time limit: 3 minutes before it, Slurm sends USR1 and the task puts itself back in
# the queue (scontrol requeue); when it starts again, train.py continues from the last
# completed epoch (checkpoints_effb2/<run name>/resume_state.pth). If requeueing is
# refused, the task just times out: submit the same task numbers again, e.g.
# sbatch --array=7,12 train_array.sbatch, and those runs continue where they stopped.
# Submitting a finished run again does nothing.
#SBATCH --job-name=effb2-sweep
#SBATCH --account=eehpc-dev-2025d03-088g
#SBATCH --partition=normal-a100-40
#SBATCH --gpus=1
#SBATCH --cpus-per-task=8
#SBATCH --time=03:00:00
#SBATCH --array=1-24%4
#SBATCH --output=%x-%A_%a.out
#SBATCH --open-mode=append
#SBATCH --requeue
#SBATCH --signal=B:USR1@180

module load Python/3.12.3-GCCcore-13.3.0
source /projects/EEHPC-DEV-2025D03-088/manuelcampagnolo/venvs/effb2/bin/activate

export EFFB2_WORKDIR=/projects/EEHPC-DEV-2025D03-088/manuelcampagnolo/effb2/data
cd /projects/EEHPC-DEV-2025D03-088/manuelcampagnolo/effb2/code

GRID=${GRID:-sweeps/loss_grid.tsv}
LINE=$(sed -n "${SLURM_ARRAY_TASK_ID}p" "$GRID" | tr -d '\r')
if [ -z "$LINE" ]; then
    echo "No line ${SLURM_ARRAY_TASK_ID} in $GRID" >&2
    exit 1
fi
export EFFB2_RUN_NAME="${LINE%%$'\t'*}"
export EFFB2_OVERRIDES="${LINE#*$'\t'}"

# Compute nodes have no internet: the ImageNet weights come from a cache in the project
# folder, filled once on a login node with
#   HF_HOME=$CACHE/huggingface python -c "from model import build_model; build_model('imagenet')"
CACHE=/projects/EEHPC-DEV-2025D03-088/manuelcampagnolo/cache
export HF_HOME=$CACHE/huggingface TORCH_HOME=$CACHE/torch HF_HUB_OFFLINE=1

# Requeue only if at least one epoch was completed since this start, so a run that
# cannot train (e.g. a missing file) fails instead of requeueing for ever.
PROGRESS=$EFFB2_WORKDIR/checkpoints_effb2/$EFFB2_RUN_NAME/epochs_done.txt
START=$(date +%s)
requeue() {
    local done_now
    done_now=$(cat "$PROGRESS" 2>/dev/null || echo 0)
    if [ "$done_now" = finished ]; then
        echo "$(date '+%F %T')  time limit near but training has finished: not requeueing"
    elif [ "$(stat -c %Y "$PROGRESS" 2>/dev/null || echo 0)" -gt "$START" ]; then   # written since the start
        echo "$(date '+%F %T')  time limit near after epoch $done_now: requeueing task ${SLURM_ARRAY_TASK_ID} (job ${SLURM_JOB_ID})"
        scontrol requeue "${SLURM_JOB_ID}"
    else
        echo "$(date '+%F %T')  time limit near but no epoch completed since the start: not requeueing" >&2
    fi
}
trap requeue USR1

echo "$(date '+%F %T')  task ${SLURM_ARRAY_TASK_ID}: run ${EFFB2_RUN_NAME} (restart count ${SLURM_RESTART_COUNT:-0})"
echo "Overrides: ${EFFB2_OVERRIDES}"
nvidia-smi
python train.py &   # in the background, so the trap can run while it trains
wait $!
