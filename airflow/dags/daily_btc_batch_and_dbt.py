"""
Initial Historical Bitcoin Market Analytics Batch Load & dbt Cosmos Orchestration DAG.
Pipeline Schedule: Manual / on-demand initial load (schedule=None)
Domain: BTC/USDT 1-Second Analytics
Guardrails: Verb-first task IDs, UTC timezone alignment, PEP 8 compliance.
"""

from __future__ import annotations

import os
import socket
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.request import urlopen

import pendulum
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator, get_current_context

from airflow import DAG

_SCRIPTS_DIR = str(Path(__file__).resolve().parent / "scripts")
if _SCRIPTS_DIR not in sys.path:
    sys.path.insert(0, _SCRIPTS_DIR)

import binance_historical_extract as _extract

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


DATA_DIR = Path(os.getenv("HISTORICAL_DATA_DIR", "/opt/spark/data/bronze/historical"))
MAX_EXTRACTED_BYTES = _extract.MAX_EXTRACTED_BYTES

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
        "Starting Initial Historical BTC Batch Load and dbt Star Schema"
        " transformation pipeline."
    )


def _context_with_run_conf() -> dict:
    """Include DAG-run trigger configuration in the task parameters."""
    context = get_current_context()
    dag_run = context.get("dag_run")
    conf = getattr(dag_run, "conf", None) or {}
    return {
        **context,
        "params": {
            **context.get("params", {}),
            **conf,
        },
    }


def generate_file_list() -> list[dict[str, str]]:
    """Build the ordered list of monthly and daily archives for the requested range."""
    return _extract.generate_file_list(
        _context_with_run_conf(),
        data_dir=DATA_DIR,
        now_fn=pendulum.now,
        urlopen_fn=urlopen,
        include_existing=True,
    )


def download_archive(url: str, filename: str, csv_filename: str) -> None:
    """Download, SHA-256 verify, and atomically extract a Binance Vision CSV."""
    _extract.download_archive(
        url,
        filename,
        csv_filename,
        data_dir=DATA_DIR,
        urlopen_fn=urlopen,
        max_extracted_bytes=MAX_EXTRACTED_BYTES,
    )


def run_spark_historical_ingest() -> None:
    """Submit only the CSV files planned for this Airflow run."""
    context = _context_with_run_conf()
    archives = context["ti"].xcom_pull(task_ids="generate_file_list") or []
    input_files = [str(DATA_DIR / item["csv_filename"]) for item in archives]

    if not input_files:
        print("[INFO] No archive files selected; skipping Spark ingestion.")
        return

    command = _spark_submit_command()

    if context.get("params", {}).get("initial_load", False):
        command.append("--initial-load")

    command.extend(["--input-files", *input_files])
    subprocess.check_call(command)


def _spark_submit_command() -> list[str]:
    """Build the common Spark submit command for Silver table operations."""
    return [
        os.getenv("SPARK_SUBMIT_BIN", "/opt/spark/bin/spark-submit"),
        "--master",
        os.getenv(
            "SPARK_MASTER_URL",
            os.getenv("AIRFLOW_CONN_SPARK_DEFAULT", "spark://spark-master:7077"),
        ),
        "--driver-memory",
        os.getenv("SPARK_DRIVER_MEMORY", "2G"),
        "--executor-memory",
        os.getenv("SPARK_EXECUTOR_MEMORY", "3G"),
        "--packages",
        "io.delta:delta-spark_2.12:3.1.0",
        "--conf",
        "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension",
        "--conf",
        "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "--conf",
        "spark.sql.session.timeZone=UTC",
        "--conf",
        f"spark.driver.host={os.getenv('SPARK_DRIVER_HOST') or socket.gethostbyname(socket.gethostname())}",
        "/opt/airflow/spark-jobs/batch_historical_ingest.py",
    ]


def initialize_silver_delta_table() -> None:
    """Initialize the Silver Delta table before any batch writer runs."""
    subprocess.check_call([*_spark_submit_command(), "--initialize-empty-table"])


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
        "Initial historical load: extract BTC/USDT 1s archives via Airflow,"
        " ingest to Silver Delta Lake via Spark, and build Gold Star Schema"
        " via dbt/Trino"
    ),
    schedule=None,
    start_date=datetime(2024, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    params={
        "start_date": Param(
            "2017-08-17",
            type="string",
            format="date",
        ),
        "end_date": Param(
            None,
            type=["null", "string"],
            format="date",
        ),
        "initial_load": Param(
            False,
            type="boolean",
            description=(
                "Use the one-time bulk append path. Silver must already be "
                "initialized and empty."
            ),
        ),
    },
    tags=[
        "btc",
        "initial-load",
        "historical",
        "binance",
        "spark",
        "dbt",
        "trino",
        "delta-lake",
    ],
) as dag:
    start_pipeline = EmptyOperator(task_id="start_pipeline")

    emit_pipeline_start_log = PythonOperator(
        task_id="log_pipeline_metadata",
        python_callable=log_pipeline_start,
    )

    generate_file_list_task = PythonOperator(
        task_id="generate_file_list",
        python_callable=generate_file_list,
    )

    download_archive_tasks = PythonOperator.partial(
        task_id="download_archive",
        python_callable=download_archive,
        max_active_tis_per_dag=4,
    ).expand(op_kwargs=generate_file_list_task.output)

    initialize_silver_delta_table_task = PythonOperator(
        task_id="initialize_silver_delta_table",
        python_callable=initialize_silver_delta_table,
    )

    trigger_spark_historical_ingest = PythonOperator(
        task_id="trigger_spark_historical_ingest",
        # Allow Spark to proceed when download_archive is skipped (0 pending files).
        trigger_rule="none_failed_min_one_success",
        python_callable=run_spark_historical_ingest,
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

    (start_pipeline >> emit_pipeline_start_log >> generate_file_list_task)
    generate_file_list_task >> initialize_silver_delta_table_task
    (
        [download_archive_tasks, initialize_silver_delta_table_task]
        >> trigger_spark_historical_ingest
    )
    (
        trigger_spark_historical_ingest
        >> register_trino_silver_table
        >> transform_dbt_models
        >> validate_gold_metrics
        >> end_pipeline
    )
