# Airflow image for this project: the official image plus our extra packages.
# Python 3.11 matches the local .venv so code behaves the same in both places.
FROM apache/airflow:3.4.1-python3.11

# Packages our extraction code needs. Installing alongside "apache-airflow==<version>"
# stops pip from upgrading or downgrading Airflow itself while resolving them.
COPY docker/requirements-airflow.txt /tmp/requirements-airflow.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements-airflow.txt

# dbt and Soda each get their own virtualenv. Both pin libraries (protobuf, jinja,
# opentelemetry...) that often clash with Airflow's, so keeping them out of Airflow's
# environment avoids dependency conflicts. Tasks call them by full path.
RUN python -m venv /home/airflow/dbt-venv \
 && /home/airflow/dbt-venv/bin/pip install --no-cache-dir dbt-core==1.12.8 dbt-postgres==1.11.0
RUN python -m venv /home/airflow/soda-venv \
 && /home/airflow/soda-venv/bin/pip install --no-cache-dir soda-core-postgres==3.5.6
