"""
Batch & Daily Bitcoin Market Analytics Ingestion & dbt Cosmos Orchestration DAG.
Pipeline Schedule: Triggered daily by download_binance_btcusdt_historical via
TriggerDagRunOperator, and executable on-demand for bounded backfills or
one-time initial historical loads.
Domain: BTC/USDT 1-Second Analytics
Guardrails: Verb-first task IDs, UTC timezone alignment, PEP 8 compliance.
"""

from __future__ import annotations

import importlib
import os
import shutil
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

_extract = importlib.import_module("binance_historical_extract")
_adls = importlib.import_module("adls_storage")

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
DBT_TARGET = os.getenv("DBT_TARGET", "dev")
DBT_RUN_FULL_SCAN_TESTS = (
    os.getenv("DBT_RUN_FULL_SCAN_TESTS", "false").lower() == "true"
)
DBT_EXCLUDE_SELECTORS = [] if DBT_RUN_FULL_SCAN_TESTS else ["tag:full_scan"]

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
    """Include DAG-run trigger configuration and guard against accidental backfills."""
    context = get_current_context()
    dag_run = context.get("dag_run")
    conf = getattr(dag_run, "conf", None) or {}
    resolved = _extract.resolve_run_range(context, now_fn=pendulum.now)
    return {
        **context,
        "params": {
            **context.get("params", {}),
            **conf,
            **resolved,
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


def _should_include_intraday(params: dict) -> bool:
    """Determine whether today's closed REST intraday candles should be ingested."""
    return (
        bool(params.get("include_intraday", False))
        or os.getenv("ENABLE_INTRADAY_BACKFILL", "false").lower() == "true"
    )


def _should_run_vacuum(params: dict, *, now_fn=pendulum.now) -> bool:
    """Run Delta VACUUM on Sunday UTC (weekly), or when explicitly requested."""
    if bool(params.get("run_vacuum", False)):
        return True
    mode = os.getenv("ENABLE_SILVER_VACUUM", "weekly").strip().lower()
    if mode == "true":
        return True
    if mode == "weekly":
        return now_fn("UTC").weekday() == 6
    return False


def run_spark_historical_ingest() -> None:
    """Ensure Silver table, ingest selected CSVs, and compact touched partitions in one Spark JVM."""
    _extract.set_group_writable_umask()
    context = _context_with_run_conf()
    params = context.get("params", {})
    archives = context["ti"].xcom_pull(task_ids="generate_file_list") or []
    use_adls = _adls.is_adls_enabled()
    if use_adls:
        bronze_base = _adls.resolve_bronze_uri().rstrip("/")
        input_files = [f"{bronze_base}/{item['csv_filename']}" for item in archives]
    else:
        input_files = [str(DATA_DIR / item["csv_filename"]) for item in archives]
    is_initial_load = bool(params.get("initial_load", False))

    if _should_include_intraday(params) and not is_initial_load:
        intraday_csv = _extract.fetch_intraday_klines_csv(
            data_dir=DATA_DIR,
            now_fn=pendulum.now,
            urlopen_fn=urlopen,
        )
        if intraday_csv is not None:
            if use_adls:
                input_files.append(_extract.upload_bronze_csv_to_adls(intraday_csv))
            else:
                input_files.append(str(intraday_csv))

    if not input_files:
        print("[INFO] No archive files selected; skipping Spark ingestion.")
        return

    command = [*_spark_submit_command(input_files=input_files), "--ensure-table"]

    if is_initial_load:
        command.append("--initial-load")
    elif os.getenv("ENABLE_SILVER_MAINTENANCE", "true").lower() == "true":
        command.append("--optimize-after-write")
        if _should_run_vacuum(params, now_fn=pendulum.now):
            command.append("--run-vacuum")

    command.extend(["--input-files", *input_files])
    subprocess.check_call(command)


def _spark_submit_command(input_files: list[str] | None = None) -> list[str]:
    """Build the common Spark submit command for Silver table operations."""
    spark_submit_bin = os.getenv("SPARK_SUBMIT_BIN", "/opt/spark/bin/spark-submit")
    if not (os.path.isfile(spark_submit_bin) or shutil.which(spark_submit_bin)):
        print(
            f"ERROR: {spark_submit_bin} client not found. "
            "Cannot submit batch historical ingest.",
            file=sys.stderr,
        )
        raise FileNotFoundError(f"spark-submit binary not found: {spark_submit_bin}")

    silver_output_path = os.getenv("SILVER_OUTPUT_PATH") or os.getenv("OUTPUT_DIR")
    if not silver_output_path and _adls.is_adls_enabled():
        silver_output_path = _adls.resolve_silver_uri()

    packages = _adls.get_spark_packages(
        "io.delta:delta-spark_2.12:3.1.0",
        paths=[*(input_files or []), silver_output_path or ""],
    )

    command = [
        spark_submit_bin,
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
        packages,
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
    if silver_output_path:
        command.extend(["--output-path", silver_output_path])
    return command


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
        "Triggered daily by download_binance_btcusdt_historical (or run manually"
        " for targeted backfills/initial loads): ingest BTC/USDT 1s CSVs to"
        " Silver Delta Lake via Spark and build Gold Star Schema via dbt/Trino"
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
        "include_intraday": Param(
            False,
            type="boolean",
            description=(
                "Also fetch closed 1-second candles for today (00:00 UTC to now) "
                "from Binance REST API."
            ),
        ),
        "run_vacuum": Param(
            False,
            type="boolean",
            description=(
                "Force Delta VACUUM (168h retention) after ingestion in this run "
                "(otherwise runs weekly on Sunday UTC)."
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
            target_name=DBT_TARGET,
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
                exclude=DBT_EXCLUDE_SELECTORS,
                emit_datasets=False,
            ),
        )
    else:
        dbt_exclude_flag = "" if DBT_RUN_FULL_SCAN_TESTS else " --exclude tag:full_scan"
        transform_dbt_models = BashOperator(
            task_id="transform_gold_star_schema",
            bash_command=(
                f"cd {DBT_PROJECT_DIR} && "
                f"{DBT_VENV_BIN} run --target {DBT_TARGET} --profiles-dir {DBT_PROFILES_DIR} && "
                f"{DBT_VENV_BIN} test --target {DBT_TARGET} --profiles-dir {DBT_PROFILES_DIR}{dbt_exclude_flag}"
            ),
        )

    validate_gold_metrics = BashOperator(
        task_id="validate_gold_metrics",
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

    (start_pipeline >> emit_pipeline_start_log >> generate_file_list_task)
    (
        [generate_file_list_task, download_archive_tasks]
        >> trigger_spark_historical_ingest
    )
    (
        trigger_spark_historical_ingest
        >> register_trino_silver_table
        >> transform_dbt_models
        >> validate_gold_metrics
        >> end_pipeline
    )
