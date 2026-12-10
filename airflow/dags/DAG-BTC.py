import os
import sys
from datetime import timedelta
from pathlib import Path
from urllib.request import urlopen

import pendulum
from airflow.models.param import Param
from airflow.operators.python import PythonOperator, get_current_context
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from airflow import DAG

_SCRIPTS_DIR = str(Path(__file__).resolve().parent / "scripts")
if _SCRIPTS_DIR not in sys.path:
    sys.path.insert(0, _SCRIPTS_DIR)

import binance_historical_extract as _extract

DATA_DIR = Path(os.getenv("HISTORICAL_DATA_DIR", "/opt/spark/data/bronze/historical"))

SYMBOL = _extract.SYMBOL
INTERVAL = _extract.INTERVAL

MONTHLY_URL = _extract.MONTHLY_URL
DAILY_URL = _extract.DAILY_URL
MAX_EXTRACTED_BYTES = _extract.MAX_EXTRACTED_BYTES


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


def prepare_batch_run_conf() -> dict[str, str | bool | None]:
    """Pass the same bounded date range to the downstream ingestion DAG."""
    ctx = get_current_context()
    dag_run = ctx.get("dag_run")
    params = dict(ctx.get("params") or {})

    if dag_run and dag_run.run_type == "manual":
        return {
            "start_date": params.get("start_date", "2017-08-17"),
            "end_date": params.get("end_date"),
            "initial_load": bool(params.get("initial_load", False)),
        }

    today = pendulum.now("UTC").start_of("day")
    return {
        "start_date": today.subtract(days=2).to_date_string(),
        "end_date": today.subtract(days=1).to_date_string(),
        "initial_load": False,
    }


def generate_file_list() -> list[dict[str, str]]:
    """Build the ordered list of monthly and daily archives for the requested range."""
    ctx = get_current_context()
    dag_run = ctx.get("dag_run")
    params = dict(ctx.get("params") or {})
    run_conf = dict(getattr(dag_run, "conf", None) or {})
    initial_load = bool(run_conf.get("initial_load", params.get("initial_load", False)))

    if (
        dag_run
        and dag_run.run_type != "manual"
        and not initial_load
        and params.get("start_date") == "2017-08-17"
    ):
        params["start_date"] = pendulum.now("UTC").subtract(days=2).to_date_string()

    patched_ctx = {**ctx, "params": params}
    return _extract.generate_file_list(
        patched_ctx,
        data_dir=DATA_DIR,
        now_fn=pendulum.now,
        urlopen_fn=urlopen,
    )


with DAG(
    dag_id="download_binance_btcusdt_historical",
    description=(
        "Download monthly historical and daily current-month BTCUSDT 1-second archives"
    ),
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule="0 4 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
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
    render_template_as_native_obj=True,
    tags=["bitcoin", "binance", "historical", "backfill"],
) as dag:
    file_list = PythonOperator(
        task_id="generate_file_list",
        python_callable=generate_file_list,
    )

    download_tasks = PythonOperator.partial(
        task_id="download_archive",
        python_callable=download_archive,
        max_active_tis_per_dag=4,
    ).expand(op_kwargs=file_list.output)

    prepare_downstream_conf = PythonOperator(
        task_id="prepare_batch_run_conf",
        python_callable=prepare_batch_run_conf,
    )

    trigger_batch_dbt = TriggerDagRunOperator(
        task_id="trigger_daily_btc_batch_and_dbt",
        trigger_dag_id="daily_btc_batch_and_dbt",
        conf=prepare_downstream_conf.output,
        trigger_rule="none_failed_min_one_success",
        wait_for_completion=False,
        poke_interval=30,
        reset_dag_run=False,
    )

    file_list >> download_tasks
    [download_tasks, prepare_downstream_conf] >> trigger_batch_dbt
