"""P2 — DockerOperator variant of the evaluate-agent pipeline.

This is an ADDITIVE alternative to the PythonOperator DAG in
`dags/evaluate_agent.py` (dag_id ``evaluate-agent``). That DAG is untouched and
remains the default. This one (dag_id ``evaluate-agent-docker``) runs each step
inside an isolated ``e2e-pipeline`` container via ``DockerOperator``, which is
the production-style execution-isolation path the assignment asks for.

How it works
------------
Each task launches the project image and invokes the pipeline CLI added to
``pipeline/evaluate_agent.py``::

    python -m pipeline.evaluate_agent <step> --run-id <id> [--params-json ...]

State is passed between containers through the shared ``runs/`` directory (bind-
mounted into every container), not through XComs — so a step only needs the
``run-id``. ``prepare_run`` writes ``runs/<run-id>/config.json`` and the later
steps read it back.

Docker socket requirement (see Dockerfile + docker-compose.yaml)
----------------------------------------------------------------
Two layers of Docker are involved and both rely on the HOST daemon socket:
  1. Airflow uses ``/var/run/docker.sock`` to launch these step containers.
  2. Inside the ``run_eval`` step container, the SWE-bench harness itself spawns
     per-instance test containers — also via the mounted host socket (sibling
     containers). The image ships the ``docker`` CLI for this.

Graceful import guard
---------------------
``DockerOperator`` lives in the ``apache-airflow-providers-docker`` package. If
it is not installed, this module logs a note and does NOT register a DAG, so it
never breaks DAG parsing for the PythonOperator path.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.models.dag import DAG
from airflow.models.param import Param

try:
    from airflow.providers.docker.operators.docker import DockerOperator
    from docker.types import Mount

    _DOCKER_AVAILABLE = True
except ImportError:  # provider not installed — skip registering this DAG
    _DOCKER_AVAILABLE = False


# Project root on the HOST (used to build absolute bind-mount source paths).
PROJECT_ROOT = Path(__file__).resolve().parents[1]
# The image built from the project Dockerfile (see docker-compose.yaml).
E2E_IMAGE = os.getenv("E2E_DOCKER_IMAGE", "e2e-pipeline:latest")
# On the compose host the project is bind-mounted at /opt/e2e; when Airflow runs
# on the host directly, the source path is PROJECT_ROOT itself. Allow override.
HOST_PROJECT_DIR = os.getenv("E2E_HOST_PROJECT_DIR", str(PROJECT_ROOT))


def _mounts() -> list["Mount"]:
    """Bind-mount the runs/ dir (shared state) and the Docker socket."""
    return [
        Mount(source=f"{HOST_PROJECT_DIR}/runs", target="/opt/e2e/runs", type="bind"),
        Mount(source="/var/run/docker.sock", target="/var/run/docker.sock", type="bind"),
    ]


# Env forwarded into every step container (inference/MLflow/S3 creds).
_FORWARD_ENV_KEYS = [
    "NEBIUS_API_KEY",
    "MLFLOW_TRACKING_URI",
    "MLFLOW_EXPERIMENT_NAME",
    "E2E_REMOTE_ARTIFACT_URI",
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_DEFAULT_REGION",
    "AWS_ENDPOINT_URL",
    "MSWEA_COST_TRACKING",
]


def _container_env() -> dict[str, str]:
    env = {k: os.environ[k] for k in _FORWARD_ENV_KEYS if k in os.environ}
    env.setdefault("PYTHONPATH", "/opt/e2e")
    return env


if _DOCKER_AVAILABLE:

    def _docker_task(dag: DAG, task_id: str, command: list[str], timeout: timedelta) -> DockerOperator:
        return DockerOperator(
            task_id=task_id,
            image=E2E_IMAGE,
            command=command,
            mounts=_mounts(),
            environment=_container_env(),
            working_dir="/opt/e2e",
            # Use the host daemon; do not spin up a nested docker daemon.
            docker_url="unix://var/run/docker.sock",
            network_mode="bridge",
            auto_remove="success",
            mount_tmp_dir=False,
            retries=1,
            execution_timeout=timeout,
            dag=dag,
        )

    with DAG(
        dag_id="evaluate-agent-docker",
        description="DockerOperator variant: run agent/eval steps in isolated containers.",
        start_date=datetime(2024, 1, 1),
        schedule=None,
        catchup=False,
        tags=["mlops", "swe-bench", "mini-swe-agent", "docker"],
        params={
            "split": Param("test", type="string"),
            "subset": Param("verified", type="string"),
            "workers": Param(5, type="integer", minimum=1),
            "model": Param("nebius/moonshotai/Kimi-K2.6", type="string"),
            "task_slice": Param("0:3", type="string"),
            # run_id is REQUIRED here so all step containers target the same run
            # dir (there are no XComs to carry a generated id between containers).
            "run_id": Param("docker-run", type="string"),
            "cost_limit": Param(0, type="number"),
        },
    ) as dag:
        # prepare_run gets the full params as JSON; downstream steps use run_id.
        params_json = "{{ params | tojson }}"
        run_id = "{{ params.run_id }}"

        prepare = _docker_task(
            dag,
            "prepare_run",
            ["python", "-m", "pipeline.evaluate_agent", "prepare_run", "--params-json", params_json],
            timedelta(minutes=10),
        )
        agent = _docker_task(
            dag,
            "run_agent",
            ["python", "-m", "pipeline.evaluate_agent", "run_agent", "--run-id", run_id],
            timedelta(hours=3),
        )
        evaluate = _docker_task(
            dag,
            "run_eval",
            ["python", "-m", "pipeline.evaluate_agent", "run_eval", "--run-id", run_id],
            timedelta(hours=2),
        )
        summarize = _docker_task(
            dag,
            "summarize_and_log",
            ["python", "-m", "pipeline.evaluate_agent", "summarize_and_log", "--run-id", run_id],
            timedelta(minutes=30),
        )

        prepare >> agent >> evaluate >> summarize
