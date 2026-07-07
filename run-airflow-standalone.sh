#!/usr/bin/env bash
# =============================================================================
# P8 — Launch Airflow in standalone mode for the E2E pipeline (easy-mode deploy)
# =============================================================================
# Runs Airflow's all-in-one `standalone` (webserver + scheduler + init) with the
# DAGs folder pointed at this project's dags/ and this project on PYTHONPATH so
# `import pipeline.evaluate_agent` resolves.
#
# It loads `.env` (if present) so NEBIUS_API_KEY / MLFLOW_TRACKING_URI /
# E2E_REMOTE_ARTIFACT_URI / AWS_* are available to the pipeline tasks.
#
# Usage:
#   cd NebiusPrivate/E2E
#   cp .env.example .env   # then fill in real values
#   bash run-airflow-standalone.sh
# Then open http://localhost:8080 (default admin/admin) and trigger
# `evaluate-agent` (or `evaluate-agent-docker`).
# =============================================================================
set -euo pipefail

# Resolve the project directory (this script lives at the E2E root).
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$PROJECT_DIR"

# Load .env if present (export every var defined there).
if [ -f "$PROJECT_DIR/.env" ]; then
  echo "Loading environment from $PROJECT_DIR/.env"
  set -a
  # shellcheck disable=SC1090
  . "$PROJECT_DIR/.env"
  set +a
else
  echo "WARNING: $PROJECT_DIR/.env not found. Copy .env.example to .env and fill it in."
fi

# Airflow home lives inside the project so state is easy to find/clean.
export AIRFLOW_HOME="${AIRFLOW_HOME:-$PROJECT_DIR/.airflow}"
export AIRFLOW__CORE__DAGS_FOLDER="$PROJECT_DIR/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES="${AIRFLOW__CORE__LOAD_EXAMPLES:-false}"

# Make the pipeline package importable by the DAGs.
export PYTHONPATH="$PROJECT_DIR:${PYTHONPATH:-}"

# Default MLflow to a local file store unless the user pointed at a server.
export MLFLOW_TRACKING_URI="${MLFLOW_TRACKING_URI:-file:$PROJECT_DIR/mlruns}"
export MLFLOW_EXPERIMENT_NAME="${MLFLOW_EXPERIMENT_NAME:-coding-agent-evaluation}"

mkdir -p "$AIRFLOW_HOME" "$PROJECT_DIR/runs" "$PROJECT_DIR/mlruns"

# Seed a deterministic admin password for the simple auth manager (Airflow 3.x)
# and fall back to explicit user creation for Airflow 2.x below.
echo '{"admin": "admin"}' > "$AIRFLOW_HOME/simple_auth_manager_passwords.json.generated" 2>/dev/null || true

# Prefer the project's venv/uv if available, else the system airflow.
if command -v uv >/dev/null 2>&1 && [ -f "$PROJECT_DIR/pyproject.toml" ]; then
  echo "Starting Airflow standalone via uv ..."
  # Initialise the metadata DB and ensure an admin user exists (Airflow 2.x).
  uv run airflow db migrate || uv run airflow db init || true
  uv run airflow users create \
    --username admin --password admin \
    --firstname Admin --lastname User --role Admin \
    --email admin@example.com >/dev/null 2>&1 || true
  exec uv run airflow standalone
else
  echo "Starting Airflow standalone via system airflow ..."
  airflow db migrate || airflow db init || true
  airflow users create \
    --username admin --password admin \
    --firstname Admin --lastname User --role Admin \
    --email admin@example.com >/dev/null 2>&1 || true
  exec airflow standalone
fi
