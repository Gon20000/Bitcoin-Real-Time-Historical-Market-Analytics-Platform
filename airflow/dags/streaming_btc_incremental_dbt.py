"""Streaming Incremental Bitcoin Market Analytics Orchestration DAG.

Pipeline Schedule: Every minute (* * * * *)
Domain: Continuous Silver Delta (from `spark-streaming-job`) -> Trino -> Gold

Notes:
- `kafka-producer` and `spark-streaming-job` run continuously 24/7 in Docker,
  streaming closed 1s candles into `/opt/spark/data/silver/stg_binance_klines_1s`.
- This DAG does not stop or restart Spark Streaming; it checks that Silver Delta
  is initialized, ensures Trino catalog registration, runs incremental dbt Gold,
  and verifies Gold freshness.
"""

from __future__ import annotations

import importlib
import os
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

from airflow import DAG

_SCRIPTS_DIR = str(Path(__file__).resolve().parent / "scripts")
if _SCRIPTS_DIR not in sys.path:
    sys.path.insert(0, _SCRIPTS_DIR)

_adls = importlib.import_module("adls_storage")

DBT_PROJECT_DIR = os.getenv("DBT_PROJECT_DIR", "/opt/airflow/dbt-transformations")
DBT_PROFILES_DIR = os.getenv("DBT_PROFILES_DIR", "/opt/airflow/dbt-transformations")
DBT_VENV_BIN = os.getenv("DBT_VENV_BIN", "/opt/airflow/dbt_venv/bin/dbt")
DBT_VENV_PYTHON = os.path.join(os.path.dirname(DBT_VENV_BIN), "python")
DBT_TARGET = os.getenv("DBT_TARGET", "dev")

SILVER_DELTA_DIR = _adls.resolve_silver_uri()

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


def verify_silver_delta_ready() -> None:
    """Fail fast if the continuous Spark streaming job has not initialized Silver yet."""
    silver_dir = os.getenv("SILVER_DELTA_DIR", "").strip() or _adls.resolve_silver_uri()
    if _adls.is_abfs_uri(silver_dir) or _adls.is_adls_enabled():
        client = _adls.ADLSClient()
        if not client.delta_log_exists(silver_dir):
            raise FileNotFoundError(
                f"Silver Delta log not found at {silver_dir}/_delta_log. "
                "Ensure `kafka-producer` and `spark-streaming-job` are running."
            )
        print(f"Silver Delta table ready at {silver_dir}.")
        return

    delta_log = os.path.join(silver_dir, "_delta_log")
    if not os.path.isdir(delta_log):
        raise FileNotFoundError(
            f"Silver Delta log not found at {delta_log}. "
            "Ensure `kafka-producer` and `spark-streaming-job` are running."
        )
    print(f"Silver Delta table ready at {silver_dir}.")


def register_silver_delta_table() -> None:
    """Ensure Trino schemas exist and register Silver Delta table in Trino catalog."""
    script_path = os.path.join(
        os.path.dirname(__file__), "scripts", "register_trino_silver.py"
    )
    subprocess.check_call([DBT_VENV_PYTHON, script_path])


with DAG(
    dag_id="streaming_btc_incremental_and_dbt",
    default_args=default_args,
    description=(
        "Incrementally push continuous Silver Delta streaming data into Gold"
        " Star Schema via Trino and dbt"
    ),
    schedule="* * * * *",
    start_date=datetime(2024, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    tags=["btc", "streaming", "dbt", "trino", "delta-lake"],
) as dag:
    from airflow.operators.bash import BashOperator

    start_pipeline = EmptyOperator(task_id="start_pipeline")

    verify_silver_ready = PythonOperator(
        task_id="verify_silver_delta_ready",
        python_callable=verify_silver_delta_ready,
    )

    register_trino_silver_table = PythonOperator(
        task_id="register_trino_silver_table",
        python_callable=register_silver_delta_table,
    )

    transform_gold_incremental = BashOperator(
        task_id="transform_gold_incremental",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"{DBT_VENV_BIN} run --target {DBT_TARGET} --profiles-dir {DBT_PROFILES_DIR} "
            "--select +fct_btc_klines_1s"
        ),
    )

    validate_gold_freshness = BashOperator(
        task_id="validate_gold_freshness",
        bash_command=(
            f"{DBT_VENV_PYTHON} - <<'EOF'\n"
            "import os\n"
            "from trino import dbapi\n"
            'conn = dbapi.connect(host=os.getenv("TRINO_HOST", "trino"), port=int(os.getenv("TRINO_PORT", "8080")), user=os.getenv("TRINO_USER", "admin"), catalog=os.getenv("TRINO_CATALOG", "delta"), schema=os.getenv("TRINO_GOLD_SCHEMA", "gold"))\n'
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
        >> verify_silver_ready
        >> register_trino_silver_table
        >> transform_gold_incremental
        >> validate_gold_freshness
        >> end_pipeline
    )
