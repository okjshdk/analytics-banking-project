from datetime import datetime, timedelta
import sys

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

# Thư mục chứa package ingest
PROJECT_PATH = "/opt/airflow"

if PROJECT_PATH not in sys.path:
    sys.path.insert(0, PROJECT_PATH)


def run_ingestion():

    from ingest.main import main

    main()


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}


with DAG(
    dag_id="postgres_data_ingestion",
    description="PostgreSQL ingestion pipeline",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["ingestion", "postgresql", "dwh"],
) as dag:

    ingestion_task = PythonOperator(
        task_id="run_postgres_ingestion",
        python_callable=run_ingestion,
    )

    trigger_dbt = TriggerDagRunOperator(
        task_id="trigger_dbt_dwh_pipeline",
        trigger_dag_id="dbt_dwh_no_lineage_pipeline",
        wait_for_completion=False,
    )

    ingestion_task >> trigger_dbt


