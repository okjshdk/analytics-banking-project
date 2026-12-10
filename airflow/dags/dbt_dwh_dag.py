
from datetime import datetime

from airflow.sdk import DAG

from cosmos import (
    DbtTaskGroup,
    ProjectConfig,
    ProfileConfig,
    ExecutionConfig,
)
from cosmos.constants import (
    LoadMode,
    TestBehavior,
    SourceRenderingBehavior,
)
from cosmos.config import RenderConfig


# ==========================================
# PATH CONFIGURATION
# ==========================================

DBT_PROJECT_PATH = "/opt/airflow/dbt_dwh"
DBT_EXECUTABLE_PATH = "/home/airflow/dbt-venv/bin/dbt"
DBT_PROFILES_PATH = "/opt/airflow/dbt_dwh/profiles.yml"


# ==========================================
# COSMOS CONFIGURATION
# ==========================================

project_config = ProjectConfig(
    dbt_project_path=DBT_PROJECT_PATH,
)

profile_config = ProfileConfig(
    profile_name="dbt_dwh",
    target_name="airflow",
    profiles_yml_filepath=DBT_PROFILES_PATH,
)

execution_config = ExecutionConfig(
    dbt_executable_path=DBT_EXECUTABLE_PATH,
)

render_config = RenderConfig(
    load_method=LoadMode.DBT_LS,
    test_behavior=TestBehavior.AFTER_ALL,
    source_rendering_behavior=SourceRenderingBehavior.ALL,
)


# ==========================================
# AIRFLOW DAG
# ==========================================

with DAG(
    dag_id="dbt_dwh_pipeline",
    description="Banking Data Warehouse transformation using dbt and Cosmos",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,

    # Concurrency configuration
    max_active_tasks=4,
    max_active_runs=1,

    tags=["dbt", "cosmos", "data-warehouse"],
) as dag:

    dbt_transform = DbtTaskGroup(
        group_id="dbt_transform",
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
        render_config=render_config,
    )
