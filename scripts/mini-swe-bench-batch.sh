#!/usr/bin/env bash
set -euo pipefail

SUBSET=${SUBSET:-verified}
SPLIT=${SPLIT:-test}
MODEL=${MODEL:-nebius/moonshotai/Kimi-K2.6}
TASK_SLICE=${TASK_SLICE:-0:3}
WORKERS=${WORKERS:-5}
COST_LIMIT=${COST_LIMIT:-0}
OUTPUT_DIR=${OUTPUT_DIR:-runs/manual/run-agent/trajectories}
CONFIG=${CONFIG:-mini-swe-agent/src/minisweagent/config/benchmarks/swebench.yaml}

mkdir -p "$OUTPUT_DIR"
MSWEA_COST_TRACKING=${MSWEA_COST_TRACKING:-ignore_errors} \
uv run mini-extra swebench \
  --subset "$SUBSET" \
  --split "$SPLIT" \
  --model "$MODEL" \
  --slice "$TASK_SLICE" \
  --config "$CONFIG" \
  --workers "$WORKERS" \
  --cost-limit "$COST_LIMIT" \
  -o "$OUTPUT_DIR"
