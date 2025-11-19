from datetime import datetime
from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLCheckOperator
from cosmos import DbtTaskGroup, ProjectConfig, ProfileConfig, ExecutionConfig
from cosmos.profiles import PostgresUserPasswordProfileMapping
from cosmos.constants import ExecutionMode

profile_config = ProfileConfig(
    profile_name="dbt_project",
    target_name="dev",
    profile_mapping=PostgresUserPasswordProfileMapping(
        conn_id="postgres_conn",
        profile_args={"schema": "public"},
    ),
)

with DAG(
    dag_id="non_idempotent_dag",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["dbt", "non-idempotent", "example"],
) as dag:

    extract_load = DbtTaskGroup(
        group_id="extract_and_load",
        project_config=ProjectConfig(
            project_path="/usr/local/airflow/dbt/dbt_project",
        ),
        profile_config=profile_config,
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.LOCAL,
        ),
        operator_args={"models": "staging"}  # or whatever seed/models you have
    )

    transform_bad_way = DbtTaskGroup(
        group_id="transform_non_idempotent",
        project_config=ProjectConfig(
            project_path="/usr/local/airflow/dbt/dbt_project",
        ),
        profile_config=profile_config,
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.LOCAL,
        ),
        operator_args={"models": "marts"}  # runs EVERY time → duplicates!
    )

    extract_load >> transform_bad_way
