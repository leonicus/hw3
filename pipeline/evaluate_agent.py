from __future__ import annotations

import json
import os
import shutil
import subprocess
import tarfile
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RUNS_ROOT = PROJECT_ROOT / "runs"
DEFAULT_MODEL = "nebius/moonshotai/Kimi-K2.6"

# Maps a mini-swe-agent `--subset` value to the SWE-bench harness `--dataset_name`.
# Verified against `_assignment_ref/scripts/swe-bench-eval.sh` (verified ->
# princeton-nlp/SWE-bench_Verified) and the mini-swe-agent subset naming.
SUBSET_TO_DATASET = {
    "verified": "princeton-nlp/SWE-bench_Verified",
    "lite": "princeton-nlp/SWE-bench_Lite",
    "full": "princeton-nlp/SWE-bench",
    "test": "princeton-nlp/SWE-bench",
    "multimodal": "princeton-nlp/SWE-bench_Multimodal",
}
DEFAULT_DATASET = "princeton-nlp/SWE-bench_Verified"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def derive_dataset_name(subset: str, explicit: Any = None) -> str:
    """Resolve the SWE-bench dataset name.

    An explicit override (passed via params) always wins. Otherwise the dataset
    is derived from the `subset` value using SUBSET_TO_DATASET, falling back to
    DEFAULT_DATASET for unknown subsets.
    """
    if explicit:
        return str(explicit)
    return SUBSET_TO_DATASET.get(str(subset).lower(), DEFAULT_DATASET)


def build_run_config(params: dict[str, Any] | None) -> dict[str, Any]:
    params = params or {}
    run_id = str(params.get("run_id") or f"eval-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:8]}")
    task_slice = str(params.get("task_slice") or "0:3")
    config = {
        "run_id": run_id,
        "split": str(params.get("split") or "test"),
        "subset": str(params.get("subset") or "verified"),
        "workers": int(params.get("workers") or 5),
        "model": str(params.get("model") or DEFAULT_MODEL),
        "task_slice": task_slice,
        "cost_limit": float(params.get("cost_limit") or 0),
        "dataset_name": derive_dataset_name(
            str(params.get("subset") or "verified"), params.get("dataset_name")
        ),
        "created_at": utc_now(),
        "project_root": str(PROJECT_ROOT),
    }
    return config


def prepare_run_dir(run_config: dict[str, Any]) -> str:
    run_dir = RUNS_ROOT / run_config["run_id"]
    (run_dir / "run-agent" / "trajectories").mkdir(parents=True, exist_ok=True)
    (run_dir / "run-eval" / "logs").mkdir(parents=True, exist_ok=True)
    (run_dir / "run-eval" / "reports").mkdir(parents=True, exist_ok=True)
    write_json(run_dir / "config.json", run_config)
    return str(run_dir)


def run_agent_batch(run_config: dict[str, Any], run_dir: str | Path) -> str:
    run_dir = Path(run_dir)
    agent_dir = run_dir / "run-agent"
    env = {**os.environ, "MSWEA_COST_TRACKING": "ignore_errors"}
    cmd = [
        "uv", "run", "mini-extra", "swebench",
        "--subset", run_config["subset"],
        "--split", run_config["split"],
        "--model", run_config["model"],
        "--slice", run_config["task_slice"],
        "--config", "mini-swe-agent/src/minisweagent/config/benchmarks/swebench.yaml",
        "--workers", str(run_config["workers"]),
        "--cost-limit", str(run_config["cost_limit"]),
        "-o", str(agent_dir / "trajectories"),
    ]
    run_logged(cmd, PROJECT_ROOT, env, agent_dir / "run-agent.log")
    preds = find_preds(agent_dir / "trajectories")
    target = agent_dir / "preds.json"
    if preds and preds != target:
        shutil.copy2(preds, target)
    if not target.exists():
        raise FileNotFoundError(f"mini-swe-agent did not produce {target}")
    # Real mini-swe-agent output is a dict keyed by instance_id, e.g.
    # {"<instance_id>": {"model_name_or_path", "instance_id", "model_patch"}}.
    # Validate that shape so downstream eval/metrics can rely on it.
    if not _is_valid_preds(target):
        raise ValueError(
            f"{target} is not a valid preds.json (expected a dict keyed by instance_id)"
        )
    return str(target)


def _is_valid_preds(preds_path: Path) -> bool:
    """Return True if preds.json is a dict keyed by instance_id.

    Matches the real mini-swe-agent schema (see
    `_assignment_ref/sample/trajectories/preds.json`), where each value is a
    per-instance prediction object containing `instance_id`/`model_patch`.
    """
    try:
        data = json.loads(preds_path.read_text())
    except Exception:
        return False
    if not isinstance(data, dict) or not data:
        return False
    return all(isinstance(v, dict) for v in data.values())


def run_swebench_eval(run_config: dict[str, Any], preds_path: str | Path, run_dir: str | Path) -> str:
    run_dir = Path(run_dir)
    eval_dir = run_dir / "run-eval"
    cmd = [
        "uv", "run", "python", "-m", "swebench.harness.run_evaluation",
        "--dataset_name", run_config["dataset_name"],
        "--predictions_path", str(preds_path),
        "--max_workers", str(run_config["workers"]),
        "--run_id", run_config["run_id"],
    ]
    run_logged(cmd, PROJECT_ROOT, os.environ.copy(), eval_dir / "logs" / "run-eval.log")
    collect_eval_reports(run_config, run_dir, eval_dir)
    return str(eval_dir)


def collect_eval_reports(
    run_config: dict[str, Any], run_dir: str | Path, eval_dir: str | Path
) -> list[str]:
    """Copy SWE-bench harness output into `run-eval/reports/`.

    The harness writes per-instance reports to
    `logs/run_evaluation/<split>/<model>/<instance>/report.json` (relative to the
    CWD it ran in) and a top-level summary `<model>.<run_id>.json`. Neither lands
    in the run dir by default, so we discover and copy them here to make the run
    self-contained. Discovery is robust to the harness running under either the
    project root or the run dir.
    """
    run_dir = Path(run_dir)
    reports_dir = Path(eval_dir) / "reports"
    reports_dir.mkdir(parents=True, exist_ok=True)
    copied: list[str] = []

    # The harness derives the model directory name by replacing "/" with "__".
    model_dir_name = str(run_config.get("model", "")).replace("/", "__")
    split = str(run_config.get("split", "test"))
    run_id = str(run_config.get("run_id", ""))

    # Search roots the harness may have written to.
    search_roots = [run_dir, PROJECT_ROOT, Path.cwd()]

    # 1. Per-instance reports under logs/run_evaluation/<split>/<model>/<instance>/report.json
    seen_report_dirs: set[Path] = set()
    for root in search_roots:
        eval_logs = root / "logs" / "run_evaluation"
        if not eval_logs.exists():
            continue
        for report in eval_logs.rglob("report.json"):
            instance_dir = report.parent
            if instance_dir in seen_report_dirs:
                continue
            seen_report_dirs.add(instance_dir)
            dest = reports_dir / instance_dir.name / "report.json"
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(report, dest)
            copied.append(str(dest))

    # 2. Top-level summary JSON: prefer the exact <model>.<run_id>.json name, then
    #    any <model>.*.json, then any *.json at a search root that looks like a summary.
    summary_src: Path | None = None
    candidate_names = []
    if model_dir_name and run_id:
        candidate_names.append(f"{model_dir_name}.{run_id}.json")
    for root in search_roots:
        for name in candidate_names:
            candidate = root / name
            if candidate.exists():
                summary_src = candidate
                break
        if summary_src:
            break
    if summary_src is None:
        # Fallback: glob for <model>.*.json summaries at the search roots.
        for root in search_roots:
            matches = sorted(root.glob(f"{model_dir_name}.*.json")) if model_dir_name else []
            matches = [m for m in matches if _looks_like_summary(m)]
            if matches:
                summary_src = matches[0]
                break
    if summary_src is None:
        # Last resort: any top-level JSON at a search root shaped like a summary.
        for root in search_roots:
            matches = [m for m in sorted(root.glob("*.json")) if _looks_like_summary(m)]
            if matches:
                summary_src = matches[0]
                break
    if summary_src is not None:
        dest = reports_dir / summary_src.name
        shutil.copy2(summary_src, dest)
        copied.append(str(dest))

    return copied


def _looks_like_summary(path: Path) -> bool:
    """Heuristic: a SWE-bench summary JSON has the `*_instances` count keys."""
    try:
        data = json.loads(path.read_text())
    except Exception:
        return False
    return isinstance(data, dict) and (
        "total_instances" in data or "resolved_instances" in data
    )


def collect_metrics(eval_dir: str | Path) -> dict[str, Any]:
    eval_dir = Path(eval_dir)
    metrics: dict[str, Any] = {
        "resolved": 0,
        "unresolved": 0,
        "total": 0,
        "resolution_rate": 0.0,
    }
    candidates = list(eval_dir.rglob("*.json")) + list(eval_dir.rglob("*.jsonl"))
    per_instance_agg: dict[str, Any] | None = None
    for path in candidates:
        try:
            text = path.read_text()
            data = [json.loads(line) for line in text.splitlines() if line.strip()] if path.suffix == ".jsonl" else json.loads(text)
        except Exception:
            continue
        extracted = extract_metrics(data)
        if extracted.get("_kind") == "per_instance" and extracted["total"]:
            # Aggregate per-instance report.json files as a fallback source.
            per_instance_agg = _merge_per_instance(per_instance_agg, extracted)
            continue
        if extracted["total"] > metrics["total"]:
            metrics = {k: v for k, v in extracted.items() if k != "_kind"} | {"source": str(path)}
    # Prefer the harness summary; only fall back to aggregated per-instance
    # reports if the summary produced nothing usable.
    if metrics["total"] == 0 and per_instance_agg and per_instance_agg["total"]:
        per_instance_agg.pop("_kind", None)
        metrics = per_instance_agg
    return metrics


def _merge_per_instance(agg: dict[str, Any] | None, extracted: dict[str, Any]) -> dict[str, Any]:
    if agg is None:
        agg = {"resolved": 0, "unresolved": 0, "total": 0, "resolution_rate": 0.0, "source": "per_instance_reports"}
    agg["resolved"] += extracted["resolved"]
    agg["unresolved"] += extracted["unresolved"]
    agg["total"] += extracted["total"]
    agg["resolution_rate"] = float(agg["resolved"] / agg["total"]) if agg["total"] else 0.0
    return agg


def extract_metrics(data: Any) -> dict[str, Any]:
    """Extract resolved/unresolved/total from a variety of SWE-bench outputs.

    Supports (in priority order):
    1. Real harness summary JSON with `*_instances` count keys
       (see `_assignment_ref/sample/nebius__moonshotai__Kimi-K2.6.test.json`:
       `total_instances`, `resolved_instances`, `unresolved_instances`, ...).
    2. Legacy `resolved`/`unresolved` list-or-int keys (backwards compat).
    3. Per-instance `report.json` shaped `{"<instance_id>": {"resolved": bool}}`
       (see `_assignment_ref/sample/logs/run_evaluation/.../report.json`).
    4. A single per-instance object, or a JSONL list of instance objects.
    """
    resolved = unresolved = total = 0
    kind = "summary"
    if isinstance(data, dict):
        # (1) Real SWE-bench summary schema.
        if "resolved_instances" in data or "total_instances" in data:
            resolved = _as_count(data, "resolved_instances", "resolved_ids")
            unresolved = _as_count(data, "unresolved_instances", "unresolved_ids")
            # Prefer completed_instances as the denominator (instances actually
            # evaluated); fall back to total_instances, then to resolved+unresolved.
            total = (
                int(data.get("completed_instances") or 0)
                or int(data.get("total_instances") or 0)
                or (resolved + unresolved)
            )
        # (3) Per-instance report.json: {"<instance_id>": {"resolved": bool, ...}}
        elif data and all(
            isinstance(v, dict) and ("resolved" in v or "tests_status" in v)
            for v in data.values()
        ):
            kind = "per_instance"
            for item in data.values():
                total += 1
                if bool(item.get("resolved")):
                    resolved += 1
            unresolved = max(total - resolved, 0)
        else:
            # (2) Legacy resolved/unresolved keys (list or scalar).
            if isinstance(data.get("resolved"), list):
                resolved = len(data["resolved"])
            elif isinstance(data.get("resolved"), (int, float)):
                resolved = int(data["resolved"])
            if isinstance(data.get("unresolved"), list):
                unresolved = len(data["unresolved"])
            elif isinstance(data.get("unresolved"), (int, float)):
                unresolved = int(data["unresolved"])
            total = int(data.get("total", resolved + unresolved) or resolved + unresolved)
            if not total and "instance_id" in data:
                total = 1
                resolved = int(bool(data.get("resolved", False)))
                unresolved = 1 - resolved
    elif isinstance(data, list):
        # (4) JSONL / list of instance objects.
        total = len(data)
        for item in data:
            if isinstance(item, dict) and item.get("resolved") is True:
                resolved += 1
        unresolved = max(total - resolved, 0)
    rate = float(resolved / total) if total else 0.0
    return {
        "resolved": resolved,
        "unresolved": unresolved,
        "total": total,
        "resolution_rate": rate,
        "_kind": kind,
    }


def _as_count(data: dict[str, Any], count_key: str, ids_key: str) -> int:
    """Read an instance count from either the `*_instances` int or `*_ids` list."""
    value = data.get(count_key)
    if isinstance(value, (int, float)):
        return int(value)
    ids = data.get(ids_key)
    if isinstance(ids, list):
        return len(ids)
    return 0


def summarize_and_log(run_config: dict[str, Any], run_dir: str | Path) -> dict[str, Any]:
    run_dir = Path(run_dir)
    metrics = collect_metrics(run_dir / "run-eval")
    write_json(run_dir / "metrics.json", metrics)
    archive = make_archive(run_dir)
    # P5: upload the run bundle to S3/Object Storage when configured. Returns the
    # real remote URI on success, or "not_configured"/"upload_failed" otherwise.
    remote_storage = upload_run_artifacts(run_config["run_id"], run_dir, archive)
    manifest = {
        "run_id": run_config["run_id"],
        "created_at": utc_now(),
        "files": {
            "config": "config.json",
            "predictions": "run-agent/preds.json",
            "trajectories": "run-agent/trajectories/",
            "evaluation": "run-eval/",
            "metrics": "metrics.json",
            "archive": archive.name,
        },
        "artifact_uri": str(run_dir),
        "remote_storage": remote_storage,
    }
    write_json(run_dir / "manifest.json", manifest)
    log_mlflow_run(run_config, metrics, str(run_dir))
    return metrics


def upload_run_artifacts(run_id: str, run_dir: str | Path, archive: str | Path) -> str:
    """P5 — Upload the run's `artifacts.tar.gz` to S3-compatible storage.

    Gated entirely on the `E2E_REMOTE_ARTIFACT_URI` env var (format
    `s3://<bucket>/<optional-prefix>`). When it is unset/blank the upload is
    skipped and we return "not_configured" so the manifest reflects reality.

    Auth/endpoint come from the standard boto3 env vars:
    `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_DEFAULT_REGION`, and
    (for non-AWS providers such as Nebius Object Storage / MinIO)
    `AWS_ENDPOINT_URL`.

    The upload fails GRACEFULLY: any error is swallowed and reported as
    "upload_failed" so a storage hiccup never breaks the pipeline run.

    Returns the full `s3://.../<run-id>/artifacts.tar.gz` URI on success.
    """
    remote_base = os.getenv("E2E_REMOTE_ARTIFACT_URI", "").strip()
    if not remote_base:
        return "not_configured"

    archive = Path(archive)
    if not archive.exists():
        return "not_configured"

    try:
        import boto3  # imported lazily so boto3 is only needed when uploading
    except ImportError:
        return "upload_failed"

    try:
        bucket, prefix = _parse_s3_uri(remote_base)
        key = "/".join(p for p in [prefix, run_id, archive.name] if p)
        endpoint_url = os.getenv("AWS_ENDPOINT_URL") or None
        client = boto3.client("s3", endpoint_url=endpoint_url)
        client.upload_file(str(archive), bucket, key)
        return f"s3://{bucket}/{key}"
    except Exception:
        # Never let a storage failure abort summarize_and_log.
        return "upload_failed"


def _parse_s3_uri(uri: str) -> tuple[str, str]:
    """Split an `s3://bucket/prefix` URI into (bucket, prefix)."""
    without_scheme = uri.split("://", 1)[-1].strip("/")
    parts = without_scheme.split("/", 1)
    bucket = parts[0]
    prefix = parts[1].strip("/") if len(parts) > 1 else ""
    return bucket, prefix


def log_mlflow_run(run_config: dict[str, Any], metrics: dict[str, Any], artifact_uri: str) -> None:
    try:
        import mlflow
    except ImportError:
        (Path(artifact_uri) / "mlflow-skipped.txt").write_text("mlflow is not installed; install it to log runs.\n")
        return
    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "file:" + str(PROJECT_ROOT / "mlruns")))
    mlflow.set_experiment(os.getenv("MLFLOW_EXPERIMENT_NAME", "coding-agent-evaluation"))
    with mlflow.start_run(run_name=run_config["run_id"]):
        mlflow.log_params({k: v for k, v in run_config.items() if isinstance(v, (str, int, float, bool))})
        mlflow.log_metrics({k: float(v) for k, v in metrics.items() if isinstance(v, (int, float))})
        mlflow.set_tag("artifact_uri", artifact_uri)
        mlflow.log_artifacts(artifact_uri)


def run_logged(cmd: list[str], cwd: Path, env: dict[str, str], log_path: Path) -> None:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("w") as log:
        log.write("$ " + " ".join(cmd) + "\n")
        result = subprocess.run(cmd, cwd=cwd, env=env, stdout=log, stderr=subprocess.STDOUT, text=True)
    if result.returncode != 0:
        raise subprocess.CalledProcessError(result.returncode, cmd)


def find_preds(root: Path) -> Path | None:
    direct = root / "preds.json"
    if direct.exists():
        return direct
    matches = list(root.rglob("preds.json"))
    return matches[0] if matches else None


def make_archive(run_dir: Path) -> Path:
    archive = run_dir / "artifacts.tar.gz"
    with tarfile.open(archive, "w:gz") as tar:
        for name in ["config.json", "run-agent", "run-eval", "metrics.json"]:
            path = run_dir / name
            if path.exists():
                tar.add(path, arcname=name)
    return archive


def write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")


# ---------------------------------------------------------------------------
# P2 — CLI entrypoint for the DockerOperator variant.
#
# The DockerOperator DAG (dags/evaluate_agent_docker.py) launches the
# `e2e-pipeline` image once per step, invoking:
#     python -m pipeline.evaluate_agent <step> --run-id <id> [--params-json ...]
# Each step reads/writes the shared runs/<run-id>/ dir (a mounted volume) so the
# containers pass state through the filesystem instead of Airflow XComs.
# This wraps the SAME helper functions the PythonOperator DAG uses — no logic is
# duplicated or changed.
# ---------------------------------------------------------------------------
def _load_run_config(run_id: str) -> dict[str, Any]:
    """Load a previously written runs/<run-id>/config.json."""
    config_path = RUNS_ROOT / run_id / "config.json"
    return json.loads(config_path.read_text())


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="E2E pipeline step runner (DockerOperator entrypoint)")
    sub = parser.add_subparsers(dest="step", required=True)

    p_prepare = sub.add_parser("prepare_run", help="Build config + create runs/<run-id>/ layout")
    p_prepare.add_argument("--params-json", default="{}", help="JSON string of Airflow params")

    for step in ("run_agent", "run_eval", "summarize_and_log"):
        sp = sub.add_parser(step, help=f"Run the {step} step against an existing run-id")
        sp.add_argument("--run-id", required=True)

    args = parser.parse_args(argv)

    if args.step == "prepare_run":
        params = json.loads(args.params_json)
        run_config = build_run_config(params)
        run_dir = prepare_run_dir(run_config)
        print(run_config["run_id"])  # emit run-id so the DAG can capture it
        print(run_dir)
        return 0

    run_config = _load_run_config(args.run_id)
    run_dir = RUNS_ROOT / args.run_id

    if args.step == "run_agent":
        run_agent_batch(run_config, run_dir)
    elif args.step == "run_eval":
        preds_path = run_dir / "run-agent" / "preds.json"
        run_swebench_eval(run_config, preds_path, run_dir)
    elif args.step == "summarize_and_log":
        summarize_and_log(run_config, run_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
