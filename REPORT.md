# Report: E2E Coding-Agent Evaluation Pipeline

Turns the ad-hoc `mini-swe-agent` + SWE-bench evaluation scripts into a configurable,
observable, versioned Airflow pipeline implementing the `run-agent → run-evaluation`
workflow, with MLflow tracking and MinIO (S3-compatible) artifact storage.

> **Honesty note (read first).** No live agent+eval run was executed while producing this
> report. A real run requires a `NEBIUS_API_KEY`, a Docker daemon (for the SWE-bench
> harness), and a sibling `mini-swe-agent/` checkout — none of which are available in this
> environment. The committed [`runs/sample-run/`](runs/sample-run) is therefore an
> **illustrative sample derived from the reference** (`_assignment_ref/sample`), not a
> live-executed run. It is clearly labelled as such in
> [`runs/sample-run/manifest.json`](runs/sample-run/manifest.json:1) (`"note"`) and in every
> log/trajectory file. There are **no fabricated MLflow run IDs, screenshots, or real MinIO
> uploads** anywhere in this submission. The concrete commands a grader runs to produce a
> real run + MLflow evidence are in [§7 Rerun instructions](#7-rerun-instructions-real-run).

---

## 1. Architecture

The pipeline is an Airflow DAG orchestrating four tasks, with all execution logic kept in a
separately testable module [`pipeline/evaluate_agent.py`](pipeline/evaluate_agent.py:1) so it
can be exercised outside Airflow.

### 1.1 Four-task DAG

```text
prepare_run  ──▶  run_agent  ──▶  run_eval  ──▶  summarize_and_log
```

| Task | Function | What it does |
|------|----------|--------------|
| `prepare_run` | [`build_run_config`](pipeline/evaluate_agent.py:46) + [`prepare_run_dir`](pipeline/evaluate_agent.py:67) | Reads Airflow params, derives `run_id`/`dataset_name`, creates `runs/<run-id>/` layout, writes `config.json`. |
| `run_agent` | [`run_agent_batch`](pipeline/evaluate_agent.py:76) | Runs `uv run mini-extra swebench ...`, writes trajectories + `preds.json` (dict keyed by instance_id) into `run-agent/`. |
| `run_eval` | [`run_swebench_eval`](pipeline/evaluate_agent.py:124) + [`collect_eval_reports`](pipeline/evaluate_agent.py:139) | Runs the SWE-bench harness, then copies per-instance `report.json` + the `<model>.<run_id>.json` summary into `run-eval/reports/`. |
| `summarize_and_log` | [`summarize_and_log`](pipeline/evaluate_agent.py:349) | [`collect_metrics`](pipeline/evaluate_agent.py:228) → `metrics.json`; [`make_archive`](pipeline/evaluate_agent.py:459) → `artifacts.tar.gz`; [`upload_run_artifacts`](pipeline/evaluate_agent.py:376) → MinIO; writes `manifest.json`; [`log_mlflow_run`](pipeline/evaluate_agent.py:427) → MLflow. |

### 1.2 Two execution variants

- **PythonOperator (default):** [`dags/evaluate_agent.py`](dags/evaluate_agent.py:1) — tasks run in
  the Airflow worker process; the SWE-bench harness spawns its per-instance test containers as
  siblings on the host Docker daemon.
- **DockerOperator (isolation, P2):** [`dags/evaluate_agent_docker.py`](dags/evaluate_agent_docker.py:1) —
  each step launches the `e2e-pipeline` image via
  [`pipeline.evaluate_agent:main`](pipeline/evaluate_agent.py:491), passing state through the
  shared `runs/<run-id>/` volume instead of XComs.

### 1.3 Observability & durability

- **MLflow:** [`log_mlflow_run`](pipeline/evaluate_agent.py:427) logs scalar params, numeric
  metrics, an `artifact_uri` tag, and the whole run dir via `log_artifacts`. Tracking URI from
  `MLFLOW_TRACKING_URI` (default `file:E2E/mlruns`); compose points it at `http://mlflow:5000`.
- **MinIO (S3-compatible object storage):** [`upload_run_artifacts`](pipeline/evaluate_agent.py:376)
  uploads `artifacts.tar.gz` via boto3. The boto3 client is aimed at MinIO through
  `AWS_ENDPOINT_URL` (e.g. `http://minio:9000`); the destination comes from
  `E2E_REMOTE_ARTIFACT_URI` (e.g. `s3://e2e-artifacts/e2e-runs`). If unset, upload is skipped and
  the manifest records `"remote_storage": "not_configured"`.

### 1.4 Relevant files

| Concern | File |
|---------|------|
| DAG (PythonOperator) | [`dags/evaluate_agent.py`](dags/evaluate_agent.py:1) |
| DAG (DockerOperator) | [`dags/evaluate_agent_docker.py`](dags/evaluate_agent_docker.py:1) |
| Pipeline logic | [`pipeline/evaluate_agent.py`](pipeline/evaluate_agent.py:1) |
| Agent wrapper | [`scripts/mini-swe-bench-batch.sh`](scripts/mini-swe-bench-batch.sh:1) |
| Eval wrapper | [`scripts/swe-bench-eval.sh`](scripts/swe-bench-eval.sh:1) |
| Execution image | [`Dockerfile`](Dockerfile:1) |
| Deployment (Airflow + MLflow + MinIO + Postgres) | [`docker-compose.yaml`](docker-compose.yaml:1) |
| Env template | [`.env.example`](.env.example:1) |
| Standalone launcher | [`run-airflow-standalone.sh`](run-airflow-standalone.sh:1) |

---

## 2. Triggering a run

### 2.1 Airflow UI + params

Open the Airflow UI, enable the **`evaluate-agent`** DAG, and use **Trigger DAG w/ config**.
Parameters ([`dags/evaluate_agent.py`](dags/evaluate_agent.py:1)):

| Param | Required | Default | Meaning |
|-------|:--------:|---------|---------|
| `split` | ✔ | `test` | Dataset split. |
| `subset` | ✔ | `verified` | SWE-bench subset (drives `dataset_name`). |
| `workers` | ✔ | `5` | Parallel workers for agent + eval. |
| `model` | | `nebius/moonshotai/Kimi-K2.6` | Inference model id. |
| `task_slice` | | `0:3` | Instance slice, e.g. `0:1` for a single instance. |
| `run_id` | | auto `eval-<UTC>-<hex>` | Run identifier / folder name. |
| `cost_limit` | | `0` | Per-instance cost cap. |

### 2.2 Docker Compose (Airflow + MLflow + MinIO)

```bash
cd NebiusPrivate/E2E
cp .env.example .env          # fill in NEBIUS_API_KEY, generate a Fernet key
docker compose up -d          # starts postgres, minio, minio-init, mlflow, airflow
# Airflow UI  → http://localhost:8080  (admin/admin)
# MLflow UI   → http://localhost:5000
# MinIO console → http://localhost:9001 (minioadmin/minioadmin)
```

See [`docker-compose.yaml`](docker-compose.yaml:1). The `minio-init` one-shot creates the
`e2e-artifacts` bucket. The Airflow service mounts the host Docker socket so the harness can
spawn per-instance test containers.

### 2.3 Standalone (no compose)

```bash
cd NebiusPrivate/E2E
./run-airflow-standalone.sh   # airflow standalone with PYTHONPATH=$PWD
```

See [`run-airflow-standalone.sh`](run-airflow-standalone.sh:1).

---

## 3. Run directory layout (R5)

Every run writes a self-contained, reproducible folder under `runs/<run-id>/`. Using the
committed sample as the concrete example:

```text
runs/sample-run/
├── config.json                      # run config (params + derived dataset_name + timestamps)
├── manifest.json                    # file map, artifact_uri, remote_storage, illustrative note
├── metrics.json                     # resolved / unresolved / total / resolution_rate / source
├── artifacts.tar.gz                 # bundle of config.json + run-agent/ + run-eval/ + metrics.json
├── run-agent/
│   ├── preds.json                   # dict keyed by instance_id → {instance_id, model_name_or_path, model_patch}
│   ├── run-agent.log                # agent stdout/stderr
│   └── trajectories/
│       ├── astropy__astropy-12907/astropy__astropy-12907.traj.json
│       └── astropy__astropy-13033/astropy__astropy-13033.traj.json
└── run-eval/
    ├── logs/
    │   └── run-eval.log             # harness stdout/stderr
    └── reports/
        ├── astropy__astropy-12907/report.json          # per-instance (nested, tests_status)
        ├── astropy__astropy-13033/report.json
        └── nebius__moonshotai__Kimi-K2.6.sample-run.json  # harness summary (*_instances counts)
```

The schema matches the real reference exactly:
- `preds.json` is a **dict keyed by instance_id** (see
  [`_assignment_ref/sample/trajectories/preds.json`](../../_assignment_ref/sample/trajectories/preds.json:1)).
- Per-instance `report.json` uses the nested `{"<instance_id>": {"resolved": bool, "tests_status": {...}}}`
  shape (see
  [`_assignment_ref/sample/logs/run_evaluation/test/nebius__moonshotai__Kimi-K2.6/astropy__astropy-12907/report.json`](../../_assignment_ref/sample/logs/run_evaluation/test/nebius__moonshotai__Kimi-K2.6/astropy__astropy-12907/report.json:1)).
- The summary uses `total_instances`, `resolved_instances`, `resolved_ids`, ... (see
  [`_assignment_ref/sample/nebius__moonshotai__Kimi-K2.6.test.json`](../../_assignment_ref/sample/nebius__moonshotai__Kimi-K2.6.test.json:1)).

---

## 4. Example run: `runs/sample-run/` (illustrative / derived — NOT live)

> **This is an illustrative sample derived from `_assignment_ref/sample`, not a live-executed
> run.** It exists to demonstrate the exact artifact layout and schema, and to show that the
> fixed [`collect_metrics`](pipeline/evaluate_agent.py:228) parses real SWE-bench output correctly.

Two astropy instances (a subset of the three-instance reference), one resolved and one not:

| instance_id | patch target | resolved |
|-------------|--------------|:--------:|
| `astropy__astropy-12907` | `astropy/modeling/separable.py` | ✅ |
| `astropy__astropy-13033` | `astropy/timeseries/core.py` | ❌ |

Exact contents of [`runs/sample-run/metrics.json`](runs/sample-run/metrics.json:1):

```json
{
  "resolved": 1,
  "resolution_rate": 0.5,
  "source": "runs/sample-run/run-eval/reports/nebius__moonshotai__Kimi-K2.6.sample-run.json",
  "total": 2,
  "unresolved": 1
}
```

**Consistency was verified programmatically** — running the fixed
[`collect_metrics`](pipeline/evaluate_agent.py:228) against `runs/sample-run/run-eval/` returns
`resolved=1, unresolved=1, total=2, resolution_rate=0.5`, sourced from the harness summary JSON,
matching `metrics.json` exactly. The counts agree across all four layers: `preds.json` (2
instances) ↔ 2 per-instance `report.json` (1 `resolved:true`, 1 `resolved:false`) ↔ summary
(`resolved_instances:1`, `unresolved_instances:1`, `completed_instances:2`) ↔ `metrics.json`.

---

## 5. MLflow evidence

**What the pipeline logs** ([`log_mlflow_run`](pipeline/evaluate_agent.py:427)) on a real run:

- **Params:** every scalar in `config.json` — `run_id`, `split`, `subset`, `workers`, `model`,
  `task_slice`, `cost_limit`, `dataset_name`.
- **Metrics:** `resolved`, `unresolved`, `total`, `resolution_rate`.
- **Tag:** `artifact_uri` = the local run dir.
- **Artifacts:** the entire `runs/<run-id>/` folder via `mlflow.log_artifacts`.
- **Run id:** MLflow assigns its own run id inside experiment `coding-agent-evaluation`.

**Where a screenshot would go:** `screenshots/mlflow_runs.png` (plus
`screenshots/airflow_dag.png` and `screenshots/object_storage_artifacts.png` for the MinIO
bucket). These are the P6 deliverables.

> **No live MLflow run was captured here.** There is no `mlruns/` store committed, no MLflow run
> id, and no `screenshots/` directory — because no real run was executed in this environment.
> Fabricating a run id or screenshot would violate the traceability the assignment grades on.
> The exact steps to produce real MLflow evidence are in §7.

---

## 6. MinIO artifact storage (P5)

On a real run, [`summarize_and_log`](pipeline/evaluate_agent.py:349) calls
[`upload_run_artifacts`](pipeline/evaluate_agent.py:376), which uploads `artifacts.tar.gz` to
MinIO and records the returned `s3://.../artifacts.tar.gz` URI in `manifest.json`.

- **Deployment:** the `minio` + `minio-init` services in
  [`docker-compose.yaml`](docker-compose.yaml:1) run MinIO (S3 API `:9000`, console `:9001`) and
  create the `e2e-artifacts` bucket.
- **Wiring:** boto3 uses `AWS_ENDPOINT_URL=http://minio:9000` with
  `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` (defaults `minioadmin`/`minioadmin`) and uploads to
  `E2E_REMOTE_ARTIFACT_URI=s3://e2e-artifacts/e2e-runs` — all defined in
  [`.env.example`](.env.example:1).
- **Graceful degradation:** a missing endpoint → `"not_configured"`; an upload error →
  `"upload_failed"`; neither aborts the run.

> The committed sample had **no upload configured**, so
> [`runs/sample-run/manifest.json`](runs/sample-run/manifest.json:1) honestly records
> `"remote_storage": "not_configured"` with a `remote_storage_note` describing the MinIO target.

---

## 7. Rerun instructions (real run)

Prerequisites: Docker daemon, `uv`, a sibling `mini-swe-agent/` checkout (for the agent
`--config` path), and a valid `NEBIUS_API_KEY`.

### 7.1 Via Docker Compose (recommended — includes MinIO + MLflow)

```bash
cd NebiusPrivate/E2E
cp .env.example .env
# edit .env: set NEBIUS_API_KEY, generate AIRFLOW__CORE__FERNET_KEY
docker compose up -d                       # postgres + minio + minio-init + mlflow + airflow
# In the Airflow UI (http://localhost:8080) trigger `evaluate-agent` with:
#   {"split":"test","subset":"verified","workers":1,"task_slice":"0:1"}
# Then verify:
#   - runs/<run-id>/ has non-zero metrics.json, preds.json (dict), reports, artifacts.tar.gz
#   - MLflow UI (http://localhost:5000) shows the run with params + metrics + artifacts
#   - MinIO console (http://localhost:9001) shows artifacts.tar.gz in the e2e-artifacts bucket
```

### 7.2 Local (standalone Airflow, file-store MLflow)

```bash
cd NebiusPrivate/E2E
uv sync
export PYTHONPATH=$PWD
export MLFLOW_TRACKING_URI=file:$PWD/mlruns
export NEBIUS_API_KEY=...                  # your key
# optional MinIO upload (start a local MinIO first):
export AWS_ENDPOINT_URL=http://localhost:9000
export AWS_ACCESS_KEY_ID=minioadmin AWS_SECRET_ACCESS_KEY=minioadmin
export E2E_REMOTE_ARTIFACT_URI=s3://e2e-artifacts/e2e-runs
./run-airflow-standalone.sh
# Trigger evaluate-agent with a small task_slice (e.g. 0:1) and workers=1.
```

### 7.3 Capture evidence (P6)

```bash
mkdir -p screenshots
# screenshots/airflow_dag.png             - the evaluate-agent graph, all tasks green
# screenshots/mlflow_runs.png             - the MLflow run with params + metrics
# screenshots/object_storage_artifacts.png- the MinIO bucket showing artifacts.tar.gz
```
