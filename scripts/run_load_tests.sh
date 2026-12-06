#!/usr/bin/env bash
# Fixed local load stages; stability criteria are implemented in experiment.py.
set -u
cd "$(dirname "$0")/.."
mkdir -p results/logs
: > results/logs/phase_c_load_exitcodes.txt
for load_spec in 1000:777 2000:778 3000:779; do
  IFS=: read -r offered_rate run_seed <<< "$load_spec"
  if docker compose -f docker/docker-compose.yml -p log-anomaly run --rm --no-deps runner \
      python -m streaming_inference.streaming_pipeline_verify --mode load \
      --rate "$offered_rate" --duration 90 --seed "$run_seed" \
      > "results/logs/phase_c_load_${offered_rate}.log" 2>&1; then
    printf '%s 0\n' "$offered_rate" >> results/logs/phase_c_load_exitcodes.txt
  else
    stage_status=$?
    printf '%s %s\n' "$offered_rate" "$stage_status" >> results/logs/phase_c_load_exitcodes.txt
  fi
done
