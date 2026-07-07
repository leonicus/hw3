#!/usr/bin/env bash
set -euo pipefail

DATASET_NAME=${DATASET_NAME:-princeton-nlp/SWE-bench_Verified}
PREDICTIONS_PATH=${PREDICTIONS_PATH:-runs/manual/run-agent/preds.json}
MAX_WORKERS=${MAX_WORKERS:-5}
RUN_ID=${RUN_ID:-manual}

uv run python -m swebench.harness.run_evaluation \
  --dataset_name "$DATASET_NAME" \
  --predictions_path "$PREDICTIONS_PATH" \
  --max_workers "$MAX_WORKERS" \
  --run_id "$RUN_ID"
