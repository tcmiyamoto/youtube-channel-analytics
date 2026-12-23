# Airflow image for this project: the official image plus our extra packages.
# Python 3.11 matches the local .venv so code behaves the same in both places.
FROM apache/airflow:3.4.1-python3.11

# Extra Python packages for DAG tasks (empty for now; Phase 3+ adds to it).
# Installing alongside "apache-airflow==<version>" stops pip from upgrading or
# downgrading Airflow itself while resolving our packages.
COPY docker/requirements-airflow.txt /tmp/requirements-airflow.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements-airflow.txt
