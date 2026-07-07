# GAP Analysis — E2E MLOps Coding-Agent Evaluation Pipeline

> **Scope:** Read-and-analyze only. This report compares the existing student work in
> `NebiusPrivate/E2E/` against the official assignment instructions cloned from
> `https://github.com/minotru/mlops-assignment-e2e-ml-pipeline` into `c:/tmp/Nebius/_assignment_ref`.
> No code or non-markdown files were modified.

- **Assignment reference (cloned OK):** `_assignment_ref/README.md`
- **Student implementation:** `NebiusPrivate/E2E/`
- **Clone status:** SUCCESS (`git clone` exit code 0).

---

## 1. Summary of Assignment Requirements

Source: [`_assignment_ref/README.md`](../../_assignment_ref/README.md:1)

**Objective:** Turn ad-hoc `mini-swe-agent` + SWE-bench evaluation shell scripts into a configurable,
observable, versioned, and durable **Airflow** pipeline implementing the `run-agent -> run-evaluation`
workflow, with MLflow tracking and structured run artifacts.

### Core deliverables (Minimum Working Submission)

| # | Requirement | Source line |
|---|-------------|-------------|
| R1 | `dags/evaluate_agent.py` (or updated DAG) with tasks `prepare_run`, `run_agent`, `run_eval`, `summarize_and_log` | README §Phase 1 / Final Deliverables |
| R2 | Airflow params — **required:** `split`, `subset`, `workers`; **optional:** `model`, `task_slice`, `run_id`, `cost_limit`; no hard-coded experiment values | README §Airflow requirements / L46, L99 |
| R3 | `scripts/mini-swe-bench-batch.sh` (or wrapper) that runs mini-swe-agent with DAG params, writing trajectories + `preds.json` into `runs/<run-id>/run-agent/` | README Final Deliverables table |
| R4 | `scripts/swe-bench-eval.sh` (or wrapper) that evaluates `preds.json`, writing logs/reports into `runs/<run-id>/run-eval/` | README Final Deliverables table |
| R5 | Structured, reproducible `runs/<run-id>/` tree: `config.json`, `run-agent/` (`preds.json` + `trajectories/`), `run-eval/` (`logs/`, `reports/`), `metrics.json`, `manifest.json` | README §Phase 2 / L105-118 |
| R6 | **MLflow run** logging params, metrics, `run_id`, and artifact path/URI for ≥1 completed evaluation | README §Final Deliverables / L254 |
| R7 | `REPORT.md` — architecture, how to trigger the DAG, artifact layout, MLflow link/screenshot, one completed run, rerun instructions | README §Final Deliverables / L255 |

### Production-style additions (extra credit)

| # | Requirement | Source line |
|---|-------------|-------------|
| P1 | `Dockerfile` — repeatable execution env (provided in starter) | README §Production-Style / L263 |
| P2 | `DockerOperator` usage in the DAG (isolated execution vs. subprocess) | README §Production-Style / L264, L126 |
| P3 | `docker-compose.yaml` — Airflow + MLflow deployment | README §Production-Style / L265, L127 |
| P4 | `.env.example` — non-secret env template (Airflow, MLflow, Object Storage, inference creds) | README §Production-Style / L266 |
| P5 | S3 / Object Storage upload of full `runs/<run-id>/` artifacts + URI logged to MLflow | README §Production-Style / L267, L120 |
| P6 | `screenshots/airflow_dag.png`, `screenshots/mlflow_runs.png`, `screenshots/object_storage_artifacts.png` | README §Production-Style / L268-270 |
| P7 | Retries/timeouts around agent, eval, upload, MLflow steps | README §Phase 3 / L128 |
| P8 | `run-airflow-standalone.sh` for easy-mode deployment (provided in starter) | README §Deployment / L65, L231 |

### Grading weights (for prioritization)

| Area | Weight |
|---|---:|
| Configurable Airflow DAG | 35% |
| Artifact structure & reproducibility (+ S3 extra credit) | 20% |
| MLflow tracking | 15% |
| Execution isolation (DockerOperator preferred; standalone accepted) | 10% |
| Docker Compose deployment | 10% |
| Report & reproducibility | 10% |

> **Grading note (README L278):** "We care more about engineering judgment and traceability than
> about one lucky metric. A weak result with excellent provenance is better than a pasted number
> nobody can reproduce."

---

## 2. Current State of the E2E Folder

Full inventory (`dir /s /b NebiusPrivate\E2E`):

```text
NebiusPrivate/E2E/
  pyproject.toml
  README.md
  REPORT.md
  dags/
    evaluate_agent.py
  pipeline/
    __init__.py
    evaluate_agent.py
  scripts/
    mini-swe-bench-batch.sh
    swe-bench-eval.sh
  runs/
    sample-run/
      config.json
      manifest.json
      metrics.json
      run-agent/
        preds.json
        trajectories/
          README.md
      run-eval/
        logs/
          run-eval.log
        reports/
          report.json
```

**What is present and well-built:**

- A decorator-based Airflow DAG [`dags/evaluate_agent.py`](dags/evaluate_agent.py:1) (`dag_id="evaluate-agent"`)
  with all four required tasks wired in order:
  [`prepare_run`](dags/evaluate_agent.py:36) → [`run_agent`](dags/evaluate_agent.py:42) →
  [`run_eval`](dags/evaluate_agent.py:47) → [`summarize_and_log`](dags/evaluate_agent.py:52).
- Testable pipeline logic separated into [`pipeline/evaluate_agent.py`](pipeline/evaluate_agent.py:1)
  with the recommended helpers: [`build_run_config`](pipeline/evaluate_agent.py:22),
  [`prepare_run_dir`](pipeline/evaluate_agent.py:41), [`run_agent_batch`](pipeline/evaluate_agent.py:50),
  [`run_swebench_eval`](pipeline/evaluate_agent.py:75), [`collect_metrics`](pipeline/evaluate_agent.py:89),
  [`summarize_and_log`](pipeline/evaluate_agent.py:131), [`log_mlflow_run`](pipeline/evaluate_agent.py:155).
- All 7 required Airflow params exposed in the DAG `params={}` block
  ([`dags/evaluate_agent.py`](dags/evaluate_agent.py:24)).
- MLflow logging implemented ([`log_mlflow_run`](pipeline/evaluate_agent.py:155)) — params, metrics,
  tags, and `log_artifacts`, with graceful fallback when mlflow is not installed.
- A `runs/sample-run/` directory demonstrating the target artifact layout, plus `REPORT.md` and `README.md`.

---

## 3. Detailed Gap Table

| Requirement | Status | Evidence (file paths) | What needs to happen |
|---|---|---|---|
| **R1** Four-task DAG | **DONE** | [`dags/evaluate_agent.py`](dags/evaluate_agent.py:34) tasks at L36/42/47/52 | None. DAG structure matches spec. |
| **R2** Configurable params, no hard-coding | **DONE** | [`dags/evaluate_agent.py`](dags/evaluate_agent.py:24); defaults consumed in [`build_run_config`](pipeline/evaluate_agent.py:22) | None. All 7 params present; values are defaults not hard-codes. Minor: `dataset_name` is derived only in config, not a DAG param (acceptable). |
| **R3** Agent wrapper writes to `run-agent/` | **DONE (subprocess)** | [`run_agent_batch`](pipeline/evaluate_agent.py:50); [`scripts/mini-swe-bench-batch.sh`](scripts/mini-swe-bench-batch.sh:1) | Works via subprocess. Depends on a sibling `mini-swe-agent/` checkout for `--config` path (see Broken B3). |
| **R4** Eval wrapper writes to `run-eval/` | **DONE (subprocess)** | [`run_swebench_eval`](pipeline/evaluate_agent.py:75); [`scripts/swe-bench-eval.sh`](scripts/swe-bench-eval.sh:1) | Works via subprocess. SWE-bench harness writes logs to its own `logs/run_evaluation/...` layout, not into `run-eval/reports/` — see Broken B2. |
| **R5** Structured reproducible `runs/<run-id>/` | **PARTIAL** | [`prepare_run_dir`](pipeline/evaluate_agent.py:41), [`make_archive`](pipeline/evaluate_agent.py:187); sample at `runs/sample-run/` | Directory shape is correct. But the **sample run is a hand-made placeholder**, not a real produced run (see Broken B1). `artifacts.tar.gz` is referenced in manifest but absent from the committed sample. |
| **R6** MLflow run for ≥1 completed eval | **INCOMPLETE** | [`log_mlflow_run`](pipeline/evaluate_agent.py:155); no `mlruns/` dir committed; no screenshot | Code exists but there is **no evidence of an actual logged run** (no `mlruns/`, no screenshot, sample metrics are zeros). Produce and capture one real run. |
| **R7** `REPORT.md` | **PARTIAL** | [`REPORT.md`](REPORT.md:1) | Present and covers architecture/trigger/artifacts/rerun. **Missing:** real MLflow link/screenshot and an actual completed-run metric (L21 admits sample is "lightweight"). |
| **P1** `Dockerfile` | **MISSING** | Not in `NebiusPrivate/E2E/`; exists in starter [`_assignment_ref/Dockerfile`](../../_assignment_ref/Dockerfile:1) | Copy/author a `Dockerfile` for the E2E project. |
| **P2** `DockerOperator` in DAG | **MISSING** | DAG uses `@task` + subprocess only ([`run_logged`](pipeline/evaluate_agent.py:170)) | Add DockerOperator-based tasks (or document standalone as chosen path — still eligible for most isolation credit). |
| **P3** `docker-compose.yaml` | **MISSING** | Not present anywhere under `NebiusPrivate/E2E/` | Author a compose file deploying Airflow + MLflow. |
| **P4** `.env.example` | **MISSING** | Not present; starter has [`_assignment_ref/.env.example`](../../_assignment_ref/.env.example:1) (`NEBIUS_API_KEY=XXX`) | Add `.env.example` with `NEBIUS_API_KEY`, `MLFLOW_TRACKING_URI`, `E2E_REMOTE_ARTIFACT_URI`, Airflow vars. |
| **P5** S3/Object Storage upload | **MISSING (stubbed)** | [`summarize_and_log`](pipeline/evaluate_agent.py:131) records `E2E_REMOTE_ARTIFACT_URI` in manifest but **never uploads**; manifest shows `"remote_storage": "not_configured"` ([`runs/sample-run/manifest.json`](runs/sample-run/manifest.json:10)) | Implement an upload step (boto3/S3) and log the URI to MLflow, or document the manual upload path. |
| **P6** Screenshots | **MISSING** | No `screenshots/` directory | Add `screenshots/airflow_dag.png`, `mlflow_runs.png`, `object_storage_artifacts.png`. |
| **P7** Retries/timeouts | **PARTIAL** | DAG tasks set `retries=1` ([`dags/evaluate_agent.py`](dags/evaluate_agent.py:35)); **no `execution_timeout`** anywhere | Add `execution_timeout` to long-running tasks (agent, eval, upload). |
| **P8** `run-airflow-standalone.sh` | **MISSING** | Not present; starter has [`_assignment_ref/run-airflow-standalone.sh`](../../_assignment_ref/run-airflow-standalone.sh:1). E2E README documents inline `airflow standalone` instead ([`README.md`](README.md:18)) | Add the standalone launcher script (or keep README instructions — acceptable but a convenience gap). |

### Broken / incorrect details (present but wrong)

| ID | Issue | Evidence | Impact |
|---|---|---|---|
| **B1** | **Sample run is a fabricated placeholder, not a real run.** Predictions have empty patches; metrics are all zeros; logs are literally "Sample placeholder". | [`runs/sample-run/run-agent/preds.json`](runs/sample-run/run-agent/preds.json:1) (`"model_patch": ""`); [`runs/sample-run/metrics.json`](runs/sample-run/metrics.json:1) (all 0); [`runs/sample-run/run-eval/logs/run-eval.log`](runs/sample-run/run-eval/logs/run-eval.log:1) | Fails R5/R6/R7 "one completed run" expectation. Grading explicitly wants a reproducible real result. |
| **B2** | **`preds.json` schema mismatch.** E2E sample uses a **JSON list** of `{instance_id, model_name_or_path, model_patch}`. Real mini-swe-agent output (starter sample) is a **dict keyed by instance_id**. | E2E: [`runs/sample-run/run-agent/preds.json`](runs/sample-run/run-agent/preds.json:1) (list); Reference: [`_assignment_ref/sample/trajectories/preds.json`](../../_assignment_ref/sample/trajectories/preds.json:1) (dict) | The hand-made sample doesn't match the format a real run produces. The DAG copies whatever `mini-extra swebench` emits (correct at runtime), so this only affects the fake sample — but it misleads reviewers and any format-dependent parsing. |
| **B3** | **`collect_metrics` won't parse real SWE-bench output.** It scans for keys `resolved`/`unresolved` as lists/ints, but the real SWE-bench summary uses `resolved_instances`, `unresolved_instances`, `total_instances`, `completed_instances`. | [`collect_metrics`](pipeline/evaluate_agent.py:89) + [`extract_metrics`](pipeline/evaluate_agent.py:105); Reference summary: [`_assignment_ref/sample/nebius__moonshotai__Kimi-K2.6.test.json`](../../_assignment_ref/sample/nebius__moonshotai__Kimi-K2.6.test.json:1) (`resolved_instances`, `total_instances`) | On a real run, `metrics.json` would likely be **zeros/wrong**, undermining MLflow tracking (R6) and the report metric (R7). The per-instance `report.json` uses `resolved: true` inside a nested `tests_status` block — also not matched. |
| **B4** | **Eval report location mismatch.** DAG expects reports under `runs/<run-id>/run-eval/reports/`, but SWE-bench harness writes to `logs/run_evaluation/<split>/<model>/<instance>/report.json` in the CWD and a top-level `<model>.<run_id>.json` summary. | [`run_swebench_eval`](pipeline/evaluate_agent.py:75) only redirects stdout to `run-eval/logs/run-eval.log`; Reference layout: [`_assignment_ref/sample/logs/run_evaluation/test/...`](../../_assignment_ref/sample/logs/run_evaluation/test/nebius__moonshotai__Kimi-K2.6/astropy__astropy-12907/report.json:1) | Real reports/summary would **not** land in `run-eval/reports/`; `collect_metrics` (which scans `run-eval/`) would find nothing. Need to move/copy harness output into the run dir. |
| **B5** | **`dataset_name` not derived from `subset`/`split`.** Hard-defaulted to `princeton-nlp/SWE-bench_Verified` regardless of `subset`. | [`build_run_config`](pipeline/evaluate_agent.py:34) | If a user sets `subset` to something other than `verified`, the eval dataset won't follow. Minor but a hidden coupling / partial hard-code. |
| **B6** | **Config-path dependency on external checkout.** `run_agent_batch` passes `--config mini-swe-agent/src/minisweagent/config/benchmarks/swebench.yaml`, a relative path into a sibling repo not present in E2E. | [`run_agent_batch`](pipeline/evaluate_agent.py:60); [`scripts/mini-swe-bench-batch.sh`](scripts/mini-swe-bench-batch.sh:11) | Run will fail unless the `mini-swe-agent` upstream repo is checked out alongside. Matches assignment setup (README L212) but is an undocumented runtime prerequisite in E2E's own README. |

---

## 4. Prioritized Remediation Actions

Ordered by grading impact and dependency.

### P0 — Produce a real, reproducible run (unlocks R5/R6/R7, ~45% of grade)
1. **Provision prerequisites:** VM/env with `uv`, a sibling `mini-swe-agent/` checkout (for the
   `--config` path, B6), and `NEBIUS_API_KEY`. See [`_assignment_ref/README.md`](../../_assignment_ref/README.md:200).
2. **Fix `collect_metrics` (B3):** parse the real SWE-bench summary keys
   (`resolved_instances`, `unresolved_instances`, `total_instances`, `completed_instances`) and/or
   aggregate per-instance `report.json` `resolved` booleans. Target file:
   [`pipeline/evaluate_agent.py`](pipeline/evaluate_agent.py:89).
3. **Fix eval output capture (B4):** after running the harness, copy/move
   `logs/run_evaluation/<split>/<model>/<instance>/` and the top-level `<model>.<run_id>.json`
   summary into `runs/<run-id>/run-eval/reports/` (and logs into `run-eval/logs/`), so the run
   folder is self-contained and `collect_metrics` can find them.
4. **Trigger one small run** (`task_slice=0:1`, `workers=1`) via Airflow; confirm
   `runs/<run-id>/` contains real `preds.json` (dict form, B2), trajectories, reports, non-zero
   `metrics.json`, `manifest.json`, and `artifacts.tar.gz`.

### P1 — MLflow evidence (R6, 15%)
5. Point `MLFLOW_TRACKING_URI` at a server (or `file:` store), run the pipeline, and confirm
   params + metrics + artifact URI are logged via [`log_mlflow_run`](pipeline/evaluate_agent.py:155).
6. Capture `screenshots/mlflow_runs.png` and add the MLflow link to [`REPORT.md`](REPORT.md:1).

### P2 — Report completion (R7, 10%)
7. Update [`REPORT.md`](REPORT.md:1) with the real completed-run metrics, the MLflow link/screenshot,
   and confirmation that `runs/sample-run/` (or a new real run) is reproducible.

### P3 — Production-style additions (P1–P8, ~30% combined)
8. Add a `Dockerfile` to E2E (adapt [`_assignment_ref/Dockerfile`](../../_assignment_ref/Dockerfile:1)).
9. Add `docker-compose.yaml` for Airflow + MLflow (P3).
10. Add `.env.example` (P4) covering `NEBIUS_API_KEY`, `MLFLOW_TRACKING_URI`,
    `E2E_REMOTE_ARTIFACT_URI`, and Airflow secrets.
11. Convert (or add) `DockerOperator` tasks (P2) — or explicitly document the standalone choice.
12. Implement S3 upload in [`summarize_and_log`](pipeline/evaluate_agent.py:131) (P5) and set
    `manifest["remote_storage"]` to the real URI instead of `"not_configured"`.
13. Add `screenshots/airflow_dag.png` and `screenshots/object_storage_artifacts.png` (P6).
14. Add `execution_timeout` to DAG tasks (P7) in [`dags/evaluate_agent.py`](dags/evaluate_agent.py:34).
15. Add `run-airflow-standalone.sh` (P8) for parity with the starter.

### P4 — Correctness polish
16. Derive `dataset_name` from `subset`/`split` (B5) in
    [`build_run_config`](pipeline/evaluate_agent.py:22).
17. Document the `mini-swe-agent/` sibling-checkout prerequisite (B6) in
    [`README.md`](README.md:1), or vendor/pin the config path.
18. Regenerate the committed `runs/sample-run/` from a real run so `preds.json` uses the dict schema (B2)
    and metrics are non-zero (B1).

---

## 5. Run → Artifacts Flow (for a future deployment / how-to doc)

### Entry points
- **Airflow (primary):** DAG `evaluate-agent` in [`dags/evaluate_agent.py`](dags/evaluate_agent.py:18),
  triggered from the Airflow UI with params `split`, `subset`, `workers`, `model`, `task_slice`,
  `run_id`, `cost_limit`.
- **Shell (direct):** [`scripts/mini-swe-bench-batch.sh`](scripts/mini-swe-bench-batch.sh:1) then
  [`scripts/swe-bench-eval.sh`](scripts/swe-bench-eval.sh:1) (documented in [`README.md`](README.md:31)).
- **Library (testable):** functions in [`pipeline/evaluate_agent.py`](pipeline/evaluate_agent.py:1)
  can be called directly outside Airflow.

### Flow (task by task)
1. **`prepare_run`** → [`build_run_config`](pipeline/evaluate_agent.py:22) reads Airflow params,
   auto-generates a `run_id` if empty (`eval-<UTC>-<hex>`), then
   [`prepare_run_dir`](pipeline/evaluate_agent.py:41) creates
   `runs/<run-id>/run-agent/trajectories/`, `runs/<run-id>/run-eval/logs/`,
   `runs/<run-id>/run-eval/reports/` and writes `config.json`.
2. **`run_agent`** → [`run_agent_batch`](pipeline/evaluate_agent.py:50) shells out to
   `uv run mini-extra swebench ...` (env `MSWEA_COST_TRACKING=ignore_errors`), writing trajectories
   into `run-agent/trajectories/` and logging to `run-agent/run-agent.log`. It then locates
   `preds.json` via [`find_preds`](pipeline/evaluate_agent.py:179) and copies it to
   `run-agent/preds.json`. Raises if predictions are absent.
3. **`run_eval`** → [`run_swebench_eval`](pipeline/evaluate_agent.py:75) shells out to
   `uv run python -m swebench.harness.run_evaluation --predictions_path <preds> --run_id <run-id>`,
   logging to `run-eval/logs/run-eval.log`. **(Caveat B4:** harness reports currently land in the
   harness's own `logs/run_evaluation/...` tree, not yet copied into `run-eval/reports/`.)
4. **`summarize_and_log`** → [`summarize_and_log`](pipeline/evaluate_agent.py:131):
   [`collect_metrics`](pipeline/evaluate_agent.py:89) scans `run-eval/` JSON → writes `metrics.json`;
   [`make_archive`](pipeline/evaluate_agent.py:187) creates `artifacts.tar.gz` (config, run-agent,
   run-eval, metrics); writes `manifest.json` (file map + `artifact_uri` + `remote_storage`); then
   [`log_mlflow_run`](pipeline/evaluate_agent.py:155) logs params/metrics/artifacts to MLflow
   (`MLFLOW_TRACKING_URI`, default `file:E2E/mlruns`, experiment `coding-agent-evaluation`).

### Where artifacts land (target layout, per [`README.md`](README.md:42))
```text
runs/<run-id>/
  config.json          # run configuration (params + timestamps)
  run-agent/
    preds.json         # predictions (should be dict keyed by instance_id)
    trajectories/      # mini-swe-agent per-instance trajectory JSON
    run-agent.log      # agent stdout/stderr
  run-eval/
    logs/run-eval.log  # eval stdout/stderr
    reports/           # SWE-bench per-instance + summary reports (needs B4 fix)
  metrics.json         # resolved / unresolved / total / resolution_rate
  manifest.json        # file map, artifact_uri, remote_storage target
  artifacts.tar.gz     # compressed run bundle (produced at summarize step)
```

### Remote storage / MLflow
- `manifest["remote_storage"]` is populated from env `E2E_REMOTE_ARTIFACT_URI` but **no upload is
  performed** — currently `"not_configured"` in the sample
  ([`runs/sample-run/manifest.json`](runs/sample-run/manifest.json:10)).
- MLflow tracking URI defaults to a local `file:` store; set `MLFLOW_TRACKING_URI` and
  `MLFLOW_EXPERIMENT_NAME` to target a shared server.

---

## 6. Bottom Line

The **easy-mode orchestration skeleton is essentially complete and well-structured** (DAG, four tasks,
all params, MLflow code, separated testable helpers) — this covers the bulk of the 35% DAG weight.
The **major gaps are evidence and production polish**: there is **no real completed run** (the sample
is a placeholder with empty patches and zero metrics), **no MLflow/S3/screenshot evidence**, and
**no Docker/Compose/.env deployment assets**. Additionally, three **runtime-correctness bugs**
(metrics parsing B3, eval-report capture B4, preds schema B2) would cause a real run to produce empty
metrics unless fixed. Prioritize P0 (real run + B3/B4 fixes) and P1 (MLflow evidence) first, as they
unlock ~60% of the grade with the least additional scaffolding.
