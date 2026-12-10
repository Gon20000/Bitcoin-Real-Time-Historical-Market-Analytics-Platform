import os
import sys
from datetime import timedelta
from pathlib import Path
from urllib.request import urlopen

import pendulum
from airflow.models.param import Param
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.python import PythonOperator, get_current_context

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


def generate_file_list() -> list[dict[str, str]]:
    """Build the ordered list of monthly and daily archives for the requested range."""
    return _extract.generate_file_list(
        get_current_context(),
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

    trigger_batch_processing = TriggerDagRunOperator(
        task_id="trigger_batch_processing",
        trigger_dag_id="daily_btc_batch_and_dbt",
        conf={
            "start_date": "{{ params.start_date }}",
            "end_date": "{{ params.end_date }}",
        },
        trigger_rule="none_failed_min_one_success",
    )

    [file_list, download_tasks] >> trigger_batch_processing
