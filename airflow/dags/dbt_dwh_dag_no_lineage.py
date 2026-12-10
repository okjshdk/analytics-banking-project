
from datetime import datetime

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


# ==========================================
# PATH CONFIGURATION
# ==========================================

DBT_PROJECT_PATH = "/opt/airflow/dbt_dwh"
DBT_PROFILES_PATH = "/opt/airflow/dbt_dwh"
DBT_EXECUTABLE_PATH = "/home/airflow/dbt-venv/bin/dbt"


# ==========================================
# DBT COMMAND
# ==========================================

DBT_BUILD_COMMAND = (
    f"{DBT_EXECUTABLE_PATH} build "
    f"--project-dir {DBT_PROJECT_PATH} "
    f"--profiles-dir {DBT_PROFILES_PATH} "
    f"--target airflow "
    f"--threads 4"
)


# ==========================================
# AIRFLOW DAG
# ==========================================

with DAG(
    dag_id="dbt_dwh_no_lineage_pipeline",
    description="Banking DWH - Single dbt build task",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,

    max_active_runs=1,
    max_active_tasks=1,

    tags=["dbt", "postgres", "data-warehouse"],
) as dag:

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=DBT_BUILD_COMMAND,

        # Fail DAG if dbt build fails
        do_xcom_push=False,

        # Timeout after 60 minutes
        execution_timeout=__import__("datetime").timedelta(
            minutes=60
        ),

        # Keep dbt logs visible in Airflow
        append_env=True,
    )
