
# ==================================================
# BASE IMAGE FROM PREVIOUS PROJECT
# ==================================================
FROM banking-airflow:3.2.2

USER airflow

# ==================================================
# INSTALL COSMOS
# ==================================================
RUN python -m pip install --no-cache-dir \
    "astronomer-cosmos==1.16.0"

# ==================================================
# CREATE ISOLATED DBT ENVIRONMENT
# ==================================================
RUN python -m venv /home/airflow/dbt-venv

RUN /home/airflow/dbt-venv/bin/python -m pip install --no-cache-dir \
    "dbt-core==1.12.8" \
    "dbt-postgres==1.11.0"

# ==================================================
# VERIFY INSTALLATION
# ==================================================
RUN python -c "import cosmos; print('Cosmos installed')"

RUN /home/airflow/dbt-venv/bin/dbt --version
