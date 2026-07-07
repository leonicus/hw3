# E2E MLOps assignment: coding-agent evaluation pipeline

This folder turns the starter mini-swe-agent/SWE-bench scripts into a configurable, reproducible Airflow pipeline.

## Pipeline

The DAG is `dags/evaluate_agent.py` and has four tasks:

1. `prepare_run` builds a config from Airflow params and writes `runs/<run-id>/config.json`.
2. `run_agent` runs `mini-extra swebench` and stores trajectories plus `preds.json` under `runs/<run-id>/run-agent/`.
3. `run_eval` runs `swebench.harness.run_evaluation` against the produced predictions.
4. `summarize_and_log` extracts metrics, writes `metrics.json` and `manifest.json`, creates an archive, and logs params/metrics/artifacts to MLflow when installed.

## Airflow parameters

Required/useful params are supported without hard-coded experiment values: `split`, `subset`, `workers`, `model`, `task_slice`, `run_id`, and `cost_limit`.

## Run locally

```bash
cd E2E
uv sync
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export PYTHONPATH="$PWD:${PYTHONPATH:-}"
export MLFLOW_TRACKING_URI="file:$PWD/mlruns"
airflow standalone
```

Then open Airflow on port 8080 and trigger `evaluate-agent` with a small slice, for example `task_slice=0:1` and `workers=1`.

The shell wrappers can also be used directly:

```bash
OUTPUT_DIR=runs/manual/run-agent/trajectories TASK_SLICE=0:1 WORKERS=1 bash scripts/mini-swe-bench-batch.sh
PREDICTIONS_PATH=runs/manual/run-agent/preds.json RUN_ID=manual MAX_WORKERS=1 bash scripts/swe-bench-eval.sh
```

## Artifact layout

Each run is self-contained:

```text
runs/<run-id>/
  config.json
  run-agent/
    preds.json
    trajectories/
  run-eval/
    logs/
    reports/
  metrics.json
  manifest.json
  artifacts.tar.gz
```

For production, set `E2E_REMOTE_ARTIFACT_URI` to the S3/Object Storage prefix where `artifacts.tar.gz` should be uploaded. The manifest records that target even when the upload step is handled outside this easy-mode DAG.
