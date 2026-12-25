#!/usr/bin/env bash
# One-time Airflow setup in its OWN virtual environment (.venv-airflow).
# Airflow pins hundreds of packages; the official constraints file keeps them compatible.
# No Homebrew and no sudo needed.
set -euo pipefail

REPO="$HOME/de-lab/medallion-nyclab"
ENV_FILE="$HOME/de-lab/env.sh"
AIRFLOW_VERSION="2.10.3"

cd "$REPO"
PY="$(python3 -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
CONSTRAINTS="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PY}.txt"

echo "== Creating .venv-airflow with Python ${PY}"
python3 -m venv .venv-airflow
.venv-airflow/bin/pip install --upgrade pip
echo "== Installing apache-airflow==${AIRFLOW_VERSION} with constraints ${CONSTRAINTS}"
.venv-airflow/bin/pip install "apache-airflow==${AIRFLOW_VERSION}" --constraint "${CONSTRAINTS}"

echo "== Adding Airflow settings to ${ENV_FILE} (only lines not already there)"
add_line() { grep -qxF "$1" "$ENV_FILE" || echo "$1" >> "$ENV_FILE"; }
add_line 'export AIRFLOW_HOME="$HOME/de-lab/airflow"'                          # Airflow's DB, logs, config
add_line 'export AIRFLOW__CORE__DAGS_FOLDER="$HOME/de-lab/medallion-nyclab/dags"' # read DAGs straight from the repo
add_line 'export AIRFLOW__CORE__LOAD_EXAMPLES=False'                           # hide the ~50 example DAGs
add_line 'export OBJC_DISABLE_INITIALIZE_FORK_SAFETY=YES'                      # macOS: stops forked task crashes

echo "== Installing the FineWeb dependency into the Spark venv"
.venv-spark/bin/pip install -U datasets

echo
echo "Done. Next:"
echo "  source ~/de-lab/env.sh"
echo "  source .venv-airflow/bin/activate"
echo "  airflow standalone"
