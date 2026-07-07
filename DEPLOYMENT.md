# Deployment & Artifact-Retrieval Guide — E2E Coding-Agent Evaluation Pipeline

This is the operator guide for deploying the E2E MLOps pipeline and, most
importantly, **getting the requisite artifacts out of a run**. Every command,
port, environment variable, DAG parameter, and path below was cross-checked
against the actual repo files:
[`docker-compose.yaml`](NebiusPrivate/E2E/docker-compose.yaml:1),
[`.env.example`](NebiusPrivate/E2E/.env.example:1),
[`Dockerfile`](NebiusPrivate/E2E/Dockerfile:1),
[`run-airflow-standalone.sh`](NebiusPrivate/E2E/run-airflow-standalone.sh:1),
[`pyproject.toml`](NebiusPrivate/E2E/pyproject.toml:1),
[`dags/evaluate_agent.py`](NebiusPrivate/E2E/dags/evaluate_agent.py:1),
[`dags/evaluate_agent_docker.py`](NebiusPrivate/E2E/dags/evaluate_agent_docker.py:1),
[`pipeline/evaluate_agent.py`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:1),
[`scripts/mini-swe-bench-batch.sh`](NebiusPrivate/E2E/scripts/mini-swe-bench-batch.sh:1),
[`scripts/swe-bench-eval.sh`](NebiusPrivate/E2E/scripts/swe-bench-eval.sh:1),
and the sample run under
[`runs/sample-run/`](NebiusPrivate/E2E/runs/sample-run/config.json:1).

> **Honesty note.** A *real* run needs three external things this repo cannot
> ship: a `NEBIUS_API_KEY`, a working **Docker daemon**, and a sibling
> **`mini-swe-agent/`** checkout (see [Prerequisites](#2-prerequisites)). The
> committed [`runs/sample-run/`](NebiusPrivate/E2E/runs/sample-run/manifest.json:12)
> is an **illustrative** artifact layout ("illustrative sample derived from
> reference; not a live-executed run"), not a live run. Use it only as a map of
> what a real run's directory should look like.

---

## 1. Overview

### What the pipeline does

The pipeline turns the ad-hoc `mini-swe-agent` + SWE-bench scripts into a
four-task Airflow DAG that runs the `run-agent → run-evaluation → summarize/log`
workflow:

```mermaid
flowchart LR
  A[prepare_run] --> B[run_agent]
  B --> C[run_eval]
  C --> D[summarize_and_log]
```

| Task | Helper | What it does |
|---|---|---|
| `prepare_run` | [`build_run_config`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:46) + [`prepare_run_dir`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:67) | Reads Airflow params, auto-generates a `run_id` if blank (`eval-<UTC>-<hex>`), creates the `runs/<run-id>/` skeleton, writes `config.json`. |
| `run_agent` | [`run_agent_batch`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:76) | Shells out to `uv run mini-extra swebench …`, writes trajectories, copies `preds.json`, validates it is a dict keyed by `instance_id`. |
| `run_eval` | [`run_swebench_eval`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:124) + [`collect_eval_reports`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:139) | Runs `swebench.harness.run_evaluation`, then copies the harness's per-instance reports + summary into `run-eval/reports/`. |
| `summarize_and_log` | [`summarize_and_log`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:349) | [`collect_metrics`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:228) → `metrics.json`; [`make_archive`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:459) → `artifacts.tar.gz`; [`upload_run_artifacts`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:376) → S3/MinIO; writes `manifest.json`; [`log_mlflow_run`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:427) → MLflow. |

### What artifacts a run produces

Every completed run writes this tree under `runs/<run-id>/`:

```text
runs/<run-id>/
  config.json                       # run configuration (params + timestamps + dataset_name)
  run-agent/
    preds.json                      # predictions — dict keyed by instance_id
    run-agent.log                   # mini-swe-agent stdout/stderr
    trajectories/
      <instance_id>/                # per-instance mini-swe-agent trajectory JSON
  run-eval/
    logs/
      run-eval.log                  # SWE-bench harness stdout/stderr
    reports/
      <instance_id>/report.json     # per-instance SWE-bench report
      <model>.<run_id>.json         # harness summary (resolved_instances, total_instances, …)
  metrics.json                      # resolved / unresolved / total / resolution_rate (+ source)
  manifest.json                     # file map + artifact_uri + remote_storage URI
  artifacts.tar.gz                  # compressed bundle: config.json + run-agent/ + run-eval/ + metrics.json
```

The exact members of `artifacts.tar.gz` are fixed by
[`make_archive`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:459): `config.json`,
`run-agent`, `run-eval`, `metrics.json` (note: `manifest.json` and the tarball
itself are **not** inside the tarball).

### Where artifacts also land remotely

- **MLflow** (tracking server or file store): params, metrics, the
  `artifact_uri` tag, and the *entire run directory* via `mlflow.log_artifacts`
  ([`log_mlflow_run`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:427)).
- **MinIO / S3** (only when `E2E_REMOTE_ARTIFACT_URI` is set): the
  `artifacts.tar.gz` bundle is uploaded to
  `s3://<bucket>/<prefix>/<run-id>/artifacts.tar.gz`
  ([`upload_run_artifacts`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:376)), and
  the resulting URI is recorded in `manifest.json` under `remote_storage`.

---

## 2. Prerequisites

| Requirement | Why | Notes |
|---|---|---|
| **Docker + running daemon** | The SWE-bench harness builds one container **per task instance** to apply the patch and run tests; the DockerOperator variant also launches a container per step. | Compose mounts the host socket `/var/run/docker.sock` (see [`docker-compose.yaml`](NebiusPrivate/E2E/docker-compose.yaml:66)). On Linux the container user (`AIRFLOW_UID`) must be able to read the socket. |
| **`uv`** | Both step scripts call `uv run …` ([`mini-swe-bench-batch.sh`](NebiusPrivate/E2E/scripts/mini-swe-bench-batch.sh:15), [`swe-bench-eval.sh`](NebiusPrivate/E2E/scripts/swe-bench-eval.sh:9)). | Install: `curl -LsSf https://astral.sh/uv/install.sh \| sh`. Baked into the image via [`Dockerfile`](NebiusPrivate/E2E/Dockerfile:43). |
| **Python ≥ 3.12** | Required by [`pyproject.toml`](NebiusPrivate/E2E/pyproject.toml:6). | Provided by the image (`ubuntu:24.04` + uv venv). |
| **Sibling `mini-swe-agent/` checkout** | `run_agent` passes `--config mini-swe-agent/src/minisweagent/config/benchmarks/swebench.yaml` — a **relative path into a sibling repo** ([`run_agent_batch`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:86)). Without it, `run_agent` fails. | Clone next to the E2E project so the relative path resolves from the working dir (`PROJECT_ROOT`, the E2E folder): `git clone https://github.com/SWE-agent/mini-swe-agent.git` in the E2E dir (so `E2E/mini-swe-agent/…` exists). This is the B6 prerequisite from [`GAP_ANALYSIS.md`](NebiusPrivate/E2E/GAP_ANALYSIS.md:145). |
| **`NEBIUS_API_KEY`** | `run_agent` calls the model through Nebius Token Factory; no key ⇒ no inference. | Set in `.env` (never commit). Consumed via env in [`.env.example`](NebiusPrivate/E2E/.env.example:14). |
| **Disk + CPU** | The harness builds per-instance Docker images (multi-GB) and runs test suites. | Assignment baseline: 8 CPU / 32 GB RAM VM ([`_assignment_ref/README.md`](../../_assignment_ref/README.md:150)). Keep `task_slice` small for smoke runs. |

---

## 3. Configuration

Copy the template and fill in real values (never commit the filled-in `.env`):

```bash
cd NebiusPrivate/E2E
cp .env.example .env
```

Both [`docker-compose.yaml`](NebiusPrivate/E2E/docker-compose.yaml:32) and
[`run-airflow-standalone.sh`](NebiusPrivate/E2E/run-airflow-standalone.sh:26) load
this file. Every variable in [`.env.example`](NebiusPrivate/E2E/.env.example:1):

| Variable | Purpose | Example |
|---|---|---|
| `NEBIUS_API_KEY` | Inference credential for mini-swe-agent → Nebius Token Factory (required for a real `run_agent`). | `replace-me-with-your-nebius-api-key` |
| `E2E_MODEL` | Default model id for mini-swe-agent (can be overridden by the DAG `model` param). | `nebius/moonshotai/Kimi-K2.6` |
| `MLFLOW_TRACKING_URI` | Where the pipeline logs runs. Compose server URL from inside containers. | `http://mlflow:5000` (host: `http://localhost:5000`) |
| `MLFLOW_EXPERIMENT_NAME` | MLflow experiment the runs are grouped under. | `coding-agent-evaluation` |
| `E2E_REMOTE_ARTIFACT_URI` | **Gate** for the S3/MinIO upload. If blank, upload is skipped and manifest records `not_configured`. Format `s3://<bucket>/<optional-prefix>`. | `s3://e2e-artifacts/e2e-runs` |
| `AWS_ACCESS_KEY_ID` | S3/MinIO access key (also the MinIO root user in compose). | `minioadmin` |
| `AWS_SECRET_ACCESS_KEY` | S3/MinIO secret key (also the MinIO root password in compose). | `minioadmin` |
| `AWS_DEFAULT_REGION` | boto3 region. | `us-east-1` |
| `AWS_ENDPOINT_URL` | Points boto3 at MinIO instead of AWS S3. | `http://minio:9000` (host: `http://localhost:9000`) |
| `MINIO_BUCKET` | Bucket auto-created by the `minio-init` compose service. | `e2e-artifacts` |
| `AIRFLOW_UID` | UID for ownership of mounted volumes (Linux: `id -u`). | `50000` |
| `AIRFLOW__CORE__FERNET_KEY` | Encrypts Airflow connections/variables. | generate — see below |
| `_AIRFLOW_WWW_USER_USERNAME` | Initial admin username created by `airflow-init`. | `admin` |
| `_AIRFLOW_WWW_USER_PASSWORD` | Initial admin password. | `admin` |
| `MSWEA_COST_TRACKING` | mini-swe-agent cost-tracking mode (keeps runs alive when provider omits cost). | `ignore_errors` |

Additional env vars consumed by the **DockerOperator** variant
([`evaluate_agent_docker.py`](NebiusPrivate/E2E/dags/evaluate_agent_docker.py:58)),
also set as compose defaults:

| Variable | Purpose | Example |
|---|---|---|
| `E2E_DOCKER_IMAGE` | Image each DockerOperator step launches (compose sets `e2e-pipeline:latest`, see [`docker-compose.yaml`](NebiusPrivate/E2E/docker-compose.yaml:53)). | `e2e-pipeline:latest` |
| `E2E_HOST_PROJECT_DIR` | Host path used to build bind-mount sources for the step containers (defaults to the project root). | `/opt/e2e` |

**Generate a Fernet key** (per the comment in [`.env.example`](NebiusPrivate/E2E/.env.example:59)):

```bash
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

Paste the output into `AIRFLOW__CORE__FERNET_KEY` in `.env`.

---

## 4. Deployment Option A — Docker Compose (recommended)

From the E2E project directory:

```bash
cd NebiusPrivate/E2E
cp .env.example .env      # then edit: NEBIUS_API_KEY, FERNET_KEY, etc.
docker compose up --build -d
```

`--build` builds the `e2e-pipeline:latest` image from
[`Dockerfile`](NebiusPrivate/E2E/Dockerfile:28) (uv-installed deps + `boto3` +
`docker` CLI + pipeline/dags/scripts code).

### Services, ports, and URLs

| Service | Host URL / Port | Role |
|---|---|---|
| `postgres` | internal only | Airflow metadata DB + MLflow backend store ([`docker-compose.yaml`](NebiusPrivate/E2E/docker-compose.yaml:73)). |
| `mlflow` | `http://localhost:5000` | MLflow tracking server + UI ([`docker-compose.yaml`](NebiusPrivate/E2E/docker-compose.yaml:136)). |
| `minio` | API `http://localhost:9000`, console `http://localhost:9001` | S3-compatible object storage ([`docker-compose.yaml`](NebiusPrivate/E2E/docker-compose.yaml:94)). Login = `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`. |
| `minio-init` | one-shot | Creates the bucket via `mc mb --ignore-existing local/$MINIO_BUCKET`, then exits ([`docker-compose.yaml`](NebiusPrivate/E2E/docker-compose.yaml:115)). |
| `airflow-init` | one-shot | `airflow db migrate` + creates the admin user, then exits ([`docker-compose.yaml`](NebiusPrivate/E2E/docker-compose.yaml:162)). |
| `airflow` | `http://localhost:8080` | Airflow webserver + scheduler (LocalExecutor). Default login **admin / admin** ([`docker-compose.yaml`](NebiusPrivate/E2E/docker-compose.yaml:179)). |

The `airflow` service mounts the host Docker socket
([`docker-compose.yaml`](NebiusPrivate/E2E/docker-compose.yaml:66)) so the harness
(and the DockerOperator DAG) can spawn sibling containers on the host daemon.

### How `minio-init` creates the bucket

The one-shot `minio-init` service runs `mc` against the MinIO server:

```sh
mc alias set local http://minio:9000 "$AWS_ACCESS_KEY_ID" "$AWS_SECRET_ACCESS_KEY"
mc mb --ignore-existing "local/$MINIO_BUCKET"      # default: e2e-artifacts
mc anonymous set download "local/$MINIO_BUCKET" || true
```

### Confirm services are healthy

```bash
docker compose ps                       # postgres/minio show (healthy); init services Exited (0)
docker compose logs -f airflow          # wait for "Listening at: http://0.0.0.0:8080"
curl -sf http://localhost:8080/health   # Airflow health
curl -sf http://localhost:5000/         # MLflow UI responds
docker compose logs minio-init          # "MinIO bucket e2e-artifacts ready"
```

Then open Airflow at `http://localhost:8080` (admin / admin).

---

## 5. Deployment Option B — Airflow standalone

For an easy-mode deploy without Docker Compose, use
[`run-airflow-standalone.sh`](NebiusPrivate/E2E/run-airflow-standalone.sh:1):

```bash
cd NebiusPrivate/E2E
cp .env.example .env      # fill in NEBIUS_API_KEY at minimum
bash run-airflow-standalone.sh
```

What it sets up ([`run-airflow-standalone.sh`](NebiusPrivate/E2E/run-airflow-standalone.sh:36)):

- Loads `.env` (exports every var) so `NEBIUS_API_KEY` / `MLFLOW_*` / `AWS_*` reach the tasks.
- `AIRFLOW_HOME=$PROJECT_DIR/.airflow`, `AIRFLOW__CORE__DAGS_FOLDER=$PROJECT_DIR/dags`, and `PYTHONPATH=$PROJECT_DIR` so `import pipeline.evaluate_agent` resolves.
- Defaults `MLFLOW_TRACKING_URI` to a **local file store** `file:$PROJECT_DIR/mlruns` unless you point it at a server.
- Runs `uv run airflow db migrate`, creates admin/admin, then `uv run airflow standalone`.
- Serves the UI on `http://localhost:8080` (admin / admin).

**Limitations of standalone mode:**

- MLflow defaults to a local **file store** (`file:…/mlruns`) — no shared MLflow server UI unless you set `MLFLOW_TRACKING_URI` to an external server.
- **No MinIO** is started, so the S3 upload is effectively off unless you point `E2E_REMOTE_ARTIFACT_URI` + `AWS_ENDPOINT_URL` at an external S3-compatible provider.
- You still need Docker running on the host for the SWE-bench harness, plus the sibling `mini-swe-agent/` checkout.

---

## 6. Triggering a run

### Which DAG?

| DAG id | File | Execution model |
|---|---|---|
| `evaluate-agent` | [`dags/evaluate_agent.py`](NebiusPrivate/E2E/dags/evaluate_agent.py:18) | PythonOperator (`@task`) — steps run **in-process** in the Airflow worker via subprocess. `run_id` auto-generated if blank. |
| `evaluate-agent-docker` | [`dags/evaluate_agent_docker.py`](NebiusPrivate/E2E/dags/evaluate_agent_docker.py:113) | DockerOperator — each step runs in an isolated `e2e-pipeline` container; state passes through the shared `runs/` volume. **`run_id` is required** (defaults to `docker-run`) so all step containers target the same dir. Only registers if `apache-airflow-providers-docker` is installed. |

### Parameters

Both DAGs expose the same params
([`evaluate_agent.py`](NebiusPrivate/E2E/dags/evaluate_agent.py:24) /
[`evaluate_agent_docker.py`](NebiusPrivate/E2E/dags/evaluate_agent_docker.py:119)):

| Param | Required? | Default | Meaning |
|---|---|---|---|
| `split` | required | `test` | SWE-bench split. |
| `subset` | required | `verified` | SWE-bench subset; also derives `dataset_name` via [`derive_dataset_name`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:34) (`verified` → `princeton-nlp/SWE-bench_Verified`). |
| `workers` | required | `5` | Parallelism for both the agent (`--workers`) and eval (`--max_workers`). |
| `model` | optional | `nebius/moonshotai/Kimi-K2.6` | Model id passed to mini-swe-agent. |
| `task_slice` | optional | `0:3` | Python-style slice of instances (agent `--slice`). |
| `run_id` | optional (`evaluate-agent`) / effectively required (`evaluate-agent-docker`) | `""` / `docker-run` | Run identifier; blank ⇒ auto `eval-<UTC>-<hex>` (PythonOperator only). |
| `cost_limit` | optional | `0` | Per-run cost cap for mini-swe-agent (`--cost-limit`, `0` = unlimited). |

### A) Via the Airflow UI

1. Open `http://localhost:8080` → DAGs → `evaluate-agent`.
2. Click the ▶ trigger button → **Trigger DAG w/ config**.
3. Paste a small smoke-test config and trigger:

```json
{
  "split": "test",
  "subset": "verified",
  "workers": 1,
  "model": "nebius/moonshotai/Kimi-K2.6",
  "task_slice": "0:1",
  "run_id": "",
  "cost_limit": 0
}
```

`task_slice=0:1` and `workers=1` keep the smoke run to a single instance.

### B) Via the Airflow CLI

Inside the running Airflow container (compose) or the standalone shell:

```bash
# Compose:
docker compose exec airflow \
  airflow dags trigger evaluate-agent \
  --conf '{"split":"test","subset":"verified","workers":1,"task_slice":"0:1","run_id":"cli-smoke"}'

# Standalone (uv):
uv run airflow dags trigger evaluate-agent \
  --conf '{"split":"test","subset":"verified","workers":1,"task_slice":"0:1","run_id":"cli-smoke"}'
```

### C) Direct pipeline step invocation (no Airflow)

The pipeline ships a CLI entrypoint
([`main`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:491)) that the
DockerOperator DAG uses. You can drive the steps by hand from the E2E dir
(env from `.env` must be exported; needs `uv`, Docker, and the `mini-swe-agent/`
checkout):

```bash
cd NebiusPrivate/E2E
export $(grep -v '^#' .env | xargs)     # load .env into the shell

python -m pipeline.evaluate_agent prepare_run \
  --params-json '{"split":"test","subset":"verified","workers":1,"task_slice":"0:1","run_id":"manual-1"}'
python -m pipeline.evaluate_agent run_agent          --run-id manual-1
python -m pipeline.evaluate_agent run_eval           --run-id manual-1
python -m pipeline.evaluate_agent summarize_and_log  --run-id manual-1
```

`prepare_run` prints the `run_id` and run dir; the later steps read
`runs/<run-id>/config.json` back
([`_load_run_config`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:485)).

The equivalent raw shell path is
[`scripts/mini-swe-bench-batch.sh`](NebiusPrivate/E2E/scripts/mini-swe-bench-batch.sh:1)
then
[`scripts/swe-bench-eval.sh`](NebiusPrivate/E2E/scripts/swe-bench-eval.sh:1)
(both parameterized via env vars such as `TASK_SLICE`, `WORKERS`, `RUN_ID`).

---

## 7. Getting the artifacts from a run

This is the core deliverable: how to retrieve each artifact once a run completes.

### 7.1 Local — the `runs/<run-id>/` tree

All artifacts land under `runs/<run-id>/` on the host. With Docker Compose,
`./runs` is bind-mounted into the Airflow container at `/opt/e2e/runs`
([`docker-compose.yaml`](NebiusPrivate/E2E/docker-compose.yaml:60)), so completed
runs appear directly in `NebiusPrivate/E2E/runs/` on the host.

Use the committed [`runs/sample-run/`](NebiusPrivate/E2E/runs/sample-run/config.json:1)
as the **reference map** (it is illustrative, not live):

```text
runs/sample-run/
  config.json
  metrics.json
  manifest.json
  run-agent/
    preds.json
    run-agent.log
    trajectories/
      astropy__astropy-12907/
      astropy__astropy-13033/
  run-eval/
    logs/run-eval.log
    reports/
      astropy__astropy-12907/report.json
      astropy__astropy-13033/report.json
      nebius__moonshotai__Kimi-K2.6.sample-run.json   # harness summary
```

Inspect quickly:

```bash
cat runs/<run-id>/metrics.json
cat runs/<run-id>/manifest.json
ls  runs/<run-id>/run-eval/reports/
```

> The sample's `artifacts.tar.gz` is intentionally **absent** because the sample
> was not executed; a real run always produces it (see below).

### 7.2 `artifacts.tar.gz` — build & extract

`summarize_and_log` builds the bundle with
[`make_archive`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:459), adding exactly
`config.json`, `run-agent/`, `run-eval/`, and `metrics.json`. Extract it:

```bash
# List contents:
tar -tzf runs/<run-id>/artifacts.tar.gz

# Extract into a folder:
mkdir -p /tmp/<run-id> && tar -xzf runs/<run-id>/artifacts.tar.gz -C /tmp/<run-id>
```

This tarball is the single portable object you hand to a teammate (or that gets
uploaded to object storage).

### 7.3 MLflow (`http://localhost:5000`)

`summarize_and_log` logs to MLflow via
[`log_mlflow_run`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:427):
`set_experiment(MLFLOW_EXPERIMENT_NAME)` (default `coding-agent-evaluation`),
`log_params` (all scalar config keys), `log_metrics` (numeric `metrics.json`
values), an `artifact_uri` **tag**, and `log_artifacts(run_dir)` (the whole run
directory).

To retrieve:

1. Open `http://localhost:5000`.
2. Select the `coding-agent-evaluation` experiment.
3. Open the run whose name matches your `run_id` (set via `run_name=run_id`).
4. **Parameters** tab: `split`, `subset`, `workers`, `model`, `task_slice`, `run_id`, `cost_limit`, `dataset_name`, etc.
5. **Metrics** tab: `resolved`, `unresolved`, `total`, `resolution_rate`.
6. **Tags**: `artifact_uri` (local run-dir path).
7. **Artifacts** tab: browse/download the logged files (the full run tree).

> If MLflow is not installed, the step writes `mlflow-skipped.txt` into the run
> dir instead of failing
> ([`log_mlflow_run`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:430)).

### 7.4 MinIO / S3

**Gating.** The upload only happens when `E2E_REMOTE_ARTIFACT_URI` is set
([`upload_run_artifacts`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:393)); blank
⇒ manifest records `not_configured`. boto3 uses `AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY`, `AWS_DEFAULT_REGION`, and `AWS_ENDPOINT_URL` (the latter
points boto3 at MinIO).

**Object key layout.** The key is
`<prefix>/<run-id>/<archive-name>`
([`upload_run_artifacts`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:408)), i.e.
with `E2E_REMOTE_ARTIFACT_URI=s3://e2e-artifacts/e2e-runs`:

```text
s3://e2e-artifacts/e2e-runs/<run-id>/artifacts.tar.gz
```

**Download via the MinIO console** (`http://localhost:9001`):

1. Log in with `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`.
2. Open bucket `e2e-artifacts` → `e2e-runs/<run-id>/`.
3. Download `artifacts.tar.gz`.

**Download via the AWS CLI** (endpoint override for MinIO):

```bash
aws --endpoint-url http://localhost:9000 \
  s3 cp s3://e2e-artifacts/e2e-runs/<run-id>/artifacts.tar.gz ./artifacts.tar.gz

# Or list what's stored:
aws --endpoint-url http://localhost:9000 s3 ls s3://e2e-artifacts/e2e-runs/ --recursive
```

### 7.5 Locating remote artifacts via `manifest.json`

The run's `manifest.json` records the remote location in `remote_storage`
([`summarize_and_log`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:369)):

- Successful upload ⇒ the full `s3://<bucket>/<prefix>/<run-id>/artifacts.tar.gz` URI.
- Upload not configured ⇒ `"not_configured"` (as in the sample,
  [`runs/sample-run/manifest.json`](NebiusPrivate/E2E/runs/sample-run/manifest.json:13)).
- Upload attempted but failed ⇒ `"upload_failed"`
  ([`upload_run_artifacts`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:415)).

So `jq -r .remote_storage runs/<run-id>/manifest.json` tells you exactly where
to fetch the remote bundle.

---

## 8. Capturing evidence (P6 screenshots)

The assignment's Production-Style additions require three screenshots
([`_assignment_ref/README.md`](../../_assignment_ref/README.md:268)). Capture them
into a `screenshots/` folder in the E2E project:

| File | Capture from | Should show |
|---|---|---|
| `screenshots/airflow_dag.png` | Airflow UI, `http://localhost:8080` | The `evaluate-agent` (or `evaluate-agent-docker`) DAG with all four tasks green/completed. |
| `screenshots/mlflow_runs.png` | MLflow UI, `http://localhost:5000` | The `coding-agent-evaluation` experiment run list with logged params + metrics. |
| `screenshots/object_storage_artifacts.png` | MinIO console, `http://localhost:9001` | The `e2e-artifacts` bucket showing `e2e-runs/<run-id>/artifacts.tar.gz`. |

---

## 9. Verification / smoke checks

After a run, confirm it truly succeeded:

```bash
# 1. Metrics are non-zero / present:
cat runs/<run-id>/metrics.json           # total > 0; resolution_rate in [0,1]

# 2. preds.json is a DICT keyed by instance_id (not a list):
python -c "import json;d=json.load(open('runs/<run-id>/run-agent/preds.json'));print(type(d), list(d)[:1])"

# 3. Reports present (per-instance + harness summary):
ls runs/<run-id>/run-eval/reports/

# 4. Tarball built:
tar -tzf runs/<run-id>/artifacts.tar.gz | head

# 5. MLflow run visible:
#    open http://localhost:5000 -> coding-agent-evaluation -> <run-id>

# 6. Object in MinIO (only if E2E_REMOTE_ARTIFACT_URI set):
aws --endpoint-url http://localhost:9000 s3 ls s3://e2e-artifacts/e2e-runs/<run-id>/
```

`preds.json` being a dict keyed by `instance_id` is enforced by
[`_is_valid_preds`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:108); `run_agent`
raises if it is not, so a green run guarantees the correct schema.

---

## 10. Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| Harness can't start containers / permission denied on socket | Container user can't access `/var/run/docker.sock`. | On Linux align GIDs or adjust socket perms; ensure `AIRFLOW_UID` can read the socket (see [`docker-compose.yaml`](NebiusPrivate/E2E/docker-compose.yaml:22)). |
| `run_agent` fails: config path not found | Missing sibling `mini-swe-agent/` checkout — the `--config` path is relative ([`run_agent_batch`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:86)). | Clone `mini-swe-agent` so `mini-swe-agent/src/minisweagent/config/benchmarks/swebench.yaml` resolves from the E2E dir. |
| `run_agent` produces no predictions / auth error | `NEBIUS_API_KEY` unset or invalid. | Set it in `.env`; confirm it is exported (compose forwards it, [`docker-compose.yaml`](NebiusPrivate/E2E/docker-compose.yaml:45)). |
| `run_eval` fails building images / out of disk | Harness needs Docker + significant disk per instance. | Ensure Docker daemon is up; free disk; keep `task_slice` small (e.g. `0:1`). |
| `metrics.json` all zeros | The harness summary/reports weren't found under `run-eval/`. | Confirm [`collect_eval_reports`](NebiusPrivate/E2E/pipeline/evaluate_agent.py:139) copied `report.json` + `<model>.<run_id>.json`; these are the B3/B4 fixes tracked in [`GAP_ANALYSIS.md`](NebiusPrivate/E2E/GAP_ANALYSIS.md:142). |
| MinIO upload silently skipped | `E2E_REMOTE_ARTIFACT_URI` blank ⇒ `not_configured`. | Set it (e.g. `s3://e2e-artifacts/e2e-runs`) and confirm `AWS_ENDPOINT_URL`. |
| MinIO upload `upload_failed` in manifest | boto3 missing or endpoint/creds wrong. | `boto3` is in the image ([`Dockerfile`](NebiusPrivate/E2E/Dockerfile:57)); verify `AWS_*` + `AWS_ENDPOINT_URL`. |
| MinIO bucket missing | `minio-init` didn't run/complete. | `docker compose logs minio-init`; re-run `docker compose up -d minio-init`. |
| Airflow fails to start with Fernet errors | `AIRFLOW__CORE__FERNET_KEY` unset/invalid. | Generate one (see [Configuration](#3-configuration)) and set it in `.env`. |
| `evaluate-agent-docker` DAG not visible | `apache-airflow-providers-docker` not installed. | It's declared in [`pyproject.toml`](NebiusPrivate/E2E/pyproject.toml:17); rebuild the image. The DAG self-skips registration when the provider is absent. |

---

## 11. Cleanup

```bash
# Stop compose stack and delete volumes (postgres, mlflow-artifacts, minio-data, airflow-logs):
cd NebiusPrivate/E2E
docker compose down -v

# Remove local run artifacts:
rm -rf runs/*            # keep runs/sample-run/ if you want the illustrative reference

# Prune SWE-bench harness per-instance images to reclaim disk:
docker image prune -a --filter "label=swebench" -f
# (or broadly) docker system prune -af

# Standalone mode leaves state under .airflow/ and mlruns/:
rm -rf .airflow mlruns
```
