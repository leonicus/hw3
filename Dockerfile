# =============================================================================
# P1 — Repeatable execution environment for the coding-agent evaluation pipeline
# =============================================================================
# This image can run BOTH pipeline steps end-to-end:
#   * run_agent  -> `uv run mini-extra swebench ...`  (mini-swe-agent)
#   * run_eval   -> `uv run python -m swebench.harness.run_evaluation ...`
#
# IMPORTANT — Docker access for the SWE-bench harness ("Docker-in-Docker"):
# ------------------------------------------------------------------------
# The SWE-bench evaluation harness ITSELF launches Docker containers (one per
# task instance) to build the repo, apply the patch, and run the unit tests.
# So a container running `run_eval` needs to be able to talk to a Docker daemon.
#
# Two supported approaches (see docker-compose.yaml + REPORT.md):
#   1. HOST DOCKER SOCKET (recommended, "sibling containers"):
#      Mount the host daemon socket into this container:
#         -v /var/run/docker.sock:/var/run/docker.sock
#      The harness then spawns SWE-bench containers as *siblings* on the host
#      daemon. This is what the DockerOperator path and docker-compose use.
#      This image ships the `docker` CLI (docker.io) so it can drive that socket.
#   2. TRUE DinD: run this alongside a `docker:dind` service and point
#      DOCKER_HOST at it. Heavier and rarely needed for this assignment.
#
# The base image and uv-based dependency install mirror the assignment starter
# Dockerfile; we additionally copy the pipeline/ + dags/ code and install boto3
# for the S3 artifact upload (P5).
# =============================================================================
FROM ubuntu:24.04

# System deps:
#   ca-certificates, curl  -> TLS + downloads
#   git                    -> SWE-bench / dataset checkouts
#   docker.io              -> `docker` CLI to drive the mounted host socket (DinD note above)
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    git \
    docker.io \
 && update-ca-certificates \
 && rm -rf /var/lib/apt/lists/*

# uv: fast Python package/dependency manager (same as starter).
COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

WORKDIR /opt/e2e

# Install the exact locked dependency set first (better layer caching).
# The pipeline/DAG import: apache-airflow, mini-swe-agent, mlflow, swebench.
COPY pyproject.toml .
# uv.lock is optional here; use --locked only when it exists. We fall back to a
# plain `uv sync` so the image builds even before a lockfile is generated.
COPY uv.loc[k] ./
RUN if [ -f uv.lock ]; then uv sync --locked; else uv sync; fi

# boto3 is needed for the P5 S3/Object-Storage upload but is not a hard runtime
# dependency of the pipeline (upload is gated on env). Add it into the venv.
RUN uv pip install boto3

# Put the project venv on PATH so `python`, `mlflow`, `swebench`, etc. resolve.
ENV PATH="/opt/e2e/.venv/bin:$PATH"
# Make `import pipeline.evaluate_agent` work no matter the CWD.
ENV PYTHONPATH="/opt/e2e:${PYTHONPATH}"

# Application code. `runs/` is intentionally NOT baked in — it is a mounted
# volume (see docker-compose.yaml) so artifacts persist on the host.
COPY pipeline pipeline/
COPY dags dags/
COPY scripts scripts/
RUN chmod +x scripts/*.sh || true

# Default command is a no-op shell; the DockerOperator / compose override the
# command per task (agent vs. eval vs. upload).
CMD ["bash"]
