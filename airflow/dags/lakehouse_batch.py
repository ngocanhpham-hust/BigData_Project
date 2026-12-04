"""Run the sample batch and curate results on the active Kubernetes context."""

import os
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator

ROOT = Path(__file__).resolve().parents[2]

with DAG(
    dag_id="lakehouse_batch_sample",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Ho_Chi_Minh"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=30)},
    tags=["lakehouse"],
):
    def task(name, command):
        return BashOperator(
            task_id=name,
            bash_command=command,
            cwd=str(ROOT),
            env={
                "DBT_BIN": os.getenv("DBT_BIN", "dbt"),
                "DBT_PYTHON": os.getenv("DBT_PYTHON", "python3"),
                # Keep demo output out of the schema that holds full-data models.
                "DBT_SCHEMA": os.getenv("DBT_SCHEMA", "analytics_sample"),
                "SPARK_DRIVER_NODE_ROLE": os.getenv("SPARK_DRIVER_NODE_ROLE", ""),
            },
            append_env=True,
        )

    sample = task("land_sample", "bash analytics/pipeline.sh sample")
    batch = task(
        "spark_batch",
        "bash analytics/pipeline.sh batch RAW_PATH=s3a://raw-zone/samples/stock_prices_daily",
    )
    curate = task(
        "trino_dbt",
        "bash analytics/pipeline.sh dbt "
        + os.getenv("DIM_SYMBOL_CSV", "data/sample/dim_symbol_sample.csv"),
    )
    maintain = task("iceberg_maintenance", "bash analytics/pipeline.sh maintenance")
    sample >> batch >> curate >> maintain
