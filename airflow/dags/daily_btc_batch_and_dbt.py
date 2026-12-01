"""
Daily Bitcoin Market Analytics Batch Ingestion & dbt Cosmos Orchestration DAG.
Pipeline Schedule: Daily at midnight UTC (0 0 * * *)
Domain: BTC/USDT 1-Second Analytics
Guardrails: Verb-first task IDs, UTC timezone alignment, PEP 8 compliance.
"""

from __future__ import annotations

import os
import subprocess
from datetime import datetime, timedelta, timezone

from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

from airflow import DAG

try:
    from cosmos import (
        DbtTaskGroup,
        ExecutionConfig,
        ExecutionMode,
        ProfileConfig,
        ProjectConfig,
        RenderConfig,
        TestBehavior,
    )

    COSMOS_AVAILABLE = True
except ImportError:
    COSMOS_AVAILABLE = False


DBT_PROJECT_DIR = os.getenv("DBT_PROJECT_DIR", "/opt/airflow/dbt-transformations")
DBT_PROFILES_DIR = os.getenv("DBT_PROFILES_DIR", "/opt/airflow/dbt-transformations")
DBT_VENV_BIN = os.getenv("DBT_VENV_BIN", "/opt/airflow/dbt_venv/bin/dbt")
DBT_VENV_PYTHON = os.path.join(os.path.dirname(DBT_VENV_BIN), "python")

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}


def log_pipeline_start() -> None:
    """Log pipeline execution metadata."""
    print(
        "Starting Daily BTC Batch Ingestion and dbt Star Schema transformation"
        " pipeline."
    )


def register_silver_delta_table() -> None:
    """Ensure schemas exist and register physical Silver Delta table in Trino catalog."""
    script_path = os.path.join(
        os.path.dirname(__file__), "scripts", "register_trino_silver.py"
    )
    dbt_venv_python = os.path.join(os.path.dirname(DBT_VENV_BIN), "python")
    subprocess.check_call([dbt_venv_python, script_path])


with DAG(
    dag_id="daily_btc_batch_and_dbt",
    default_args=default_args,
    description=(
        "Extract daily historical BTC/USDT CSVs via Spark and transform into"
        " Gold Star Schema via dbt/Trino"
    ),
    schedule="0 0 * * *",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["btc", "speed-batch", "dbt", "trino", "delta-lake"],
) as dag:
    start_pipeline = EmptyOperator(task_id="start_pipeline")

    emit_pipeline_start_log = PythonOperator(
        task_id="log_pipeline_metadata",
        python_callable=log_pipeline_start,
    )

    trigger_spark_historical_ingest = BashOperator(
        task_id="trigger_spark_historical_ingest",
        bash_command=(
            "if command -v /opt/spark/bin/spark-submit >/dev/null 2>&1; then "
            "/opt/spark/bin/spark-submit "
            "--master ${SPARK_MASTER_URL:-${AIRFLOW_CONN_SPARK_DEFAULT:-spark://spark-master:7077}} "
            "--packages io.delta:delta-spark_2.12:3.1.0 "
            "--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension "
            "--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog "
            "--conf spark.sql.session.timeZone=UTC "
            "--conf spark.driver.host=${SPARK_DRIVER_HOST:-$(hostname -i)} "
            "/opt/airflow/spark-jobs/batch_historical_ingest.py; "
            "else "
            "echo 'ERROR: /opt/spark/bin/spark-submit client not found. Cannot submit batch historical ingest.' >&2; "
            "exit 1; "
            "fi"
        ),
    )

    register_trino_silver_table = PythonOperator(
        task_id="register_trino_silver_table",
        python_callable=register_silver_delta_table,
    )

    if COSMOS_AVAILABLE:
        profile_config = ProfileConfig(
            profile_name="btc_market_analytics",
            target_name="dev",
            profiles_yml_filepath=f"{DBT_PROFILES_DIR}/profiles.yml",
        )

        project_config = ProjectConfig(
            dbt_project_path=DBT_PROJECT_DIR,
        )

        execution_config = ExecutionConfig(
            dbt_executable_path=DBT_VENV_BIN,
            execution_mode=ExecutionMode.LOCAL,
        )

        transform_dbt_models = DbtTaskGroup(
            group_id="transform_gold_star_schema",
            project_config=project_config,
            profile_config=profile_config,
            execution_config=execution_config,
            render_config=RenderConfig(
                dbt_executable_path=DBT_VENV_BIN,
                test_behavior=TestBehavior.AFTER_ALL,
                emit_datasets=False,
            ),
        )
    else:
        transform_dbt_models = BashOperator(
            task_id="transform_gold_star_schema",
            bash_command=(
                f"cd {DBT_PROJECT_DIR} && "
                f"{DBT_VENV_BIN} run --profiles-dir {DBT_PROFILES_DIR} && "
                f"{DBT_VENV_BIN} test --profiles-dir {DBT_PROFILES_DIR}"
            ),
        )

    validate_gold_metrics = BashOperator(
        task_id="validate_gold_metrics",
        bash_command=(
            f"{DBT_VENV_PYTHON} - <<'EOF'\n"
            "import os\n"
            "from trino import dbapi\n"
            'conn = dbapi.connect(host=os.getenv("TRINO_HOST", "trino"), port=int(os.getenv("TRINO_PORT", "8080")), user="admin", catalog="delta", schema="gold")\n'
            "cur = conn.cursor()\n"
            "try:\n"
            '    cur.execute("SELECT MAX(fact_key) FROM fct_btc_klines_1s")\n'
            "    max_key = cur.fetchone()[0]\n"
            '    assert max_key is not None, "Validation Error: fct_btc_klines_1s is empty"\n'
            '    print(f"Validation SUCCESS: fct_btc_klines_1s latest fact_key={max_key}.")\n'
            "finally:\n"
            "    cur.close()\n"
            "    conn.close()\n"
            "EOF"
        ),
    )

    end_pipeline = EmptyOperator(task_id="end_pipeline")

    (
        start_pipeline
        >> emit_pipeline_start_log
        >> trigger_spark_historical_ingest
        >> register_trino_silver_table
        >> transform_dbt_models
        >> validate_gold_metrics
        >> end_pipeline
    )
