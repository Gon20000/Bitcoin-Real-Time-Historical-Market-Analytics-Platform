"""DAG Integrity and Governance Unit Tests."""

from __future__ import annotations

import ast
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
DAGS_DIR = REPO_ROOT / "airflow" / "dags"


def test_airflow_dag_syntax():
    """Verify that all Python DAG files parse as valid Python AST without syntax errors."""
    dag_files = list(DAGS_DIR.glob("*.py"))
    assert len(dag_files) > 0, "No DAG files discovered in airflow/dags"

    for dag_file in dag_files:
        content = dag_file.read_text(encoding="utf-8")
        parsed = ast.parse(content, filename=str(dag_file))
        assert parsed is not None, f"Failed to parse AST for {dag_file}"


def test_airflow_dag_naming_convention():
    """Verify that DAG IDs adhere to `<frequency>_<domain>_<action>` naming standard."""
    dag_path = DAGS_DIR / "daily_btc_batch_and_dbt.py"
    assert dag_path.exists(), "Expected DAG file daily_btc_batch_and_dbt.py not found"

    content = dag_path.read_text(encoding="utf-8")
    assert (
        'dag_id="daily_btc_batch_and_dbt"' in content
    ), "DAG ID does not adhere to naming conventions"


def test_airflow_dag_silver_registration_and_fail_fast():
    """Verify DAG handles silver table registration, single-JVM optimization, and fails fast if spark is unavailable."""
    dag_path = DAGS_DIR / "daily_btc_batch_and_dbt.py"
    content = dag_path.read_text(encoding="utf-8")

    assert (
        'task_id="register_trino_silver_table"' in content
    ), "DAG must include register_trino_silver_table task"
    assert (
        "SPARK_SUBMIT_BIN" in content and "FileNotFoundError" in content
    ), "DAG _spark_submit_command must fail fast when spark-submit is unavailable"
    assert (
        "register_silver_delta_table" in content
    ), "DAG must define register_silver_delta_table function"
    assert (
        "--optimize-after-write" in content
    ), "DAG must trigger partition-scoped OPTIMIZE in the same Spark session"
    assert (
        "--run-vacuum" in content
    ), "DAG must support weekly/explicit Delta VACUUM in the same Spark session"
    assert (
        "tag:full_scan" in content
    ), "DAG dbt test configuration must exclude tag:full_scan for routine runs"


def test_silver_initialization_precedes_batch_ingestion():
    """Verify the batch DAG ensures Silver schema and chains downloads before Spark ingestion."""
    dag_path = DAGS_DIR / "daily_btc_batch_and_dbt.py"
    content = " ".join(dag_path.read_text(encoding="utf-8").split())

    assert '"--ensure-table"' in content
    assert (
        "[generate_file_list_task, download_archive_tasks] "
        ">> trigger_spark_historical_ingest" in content
    )


def test_airflow_dag_scripts_exist():
    """Verify dedicated helper scripts referenced by DAG tasks exist and have valid syntax."""
    script_path = DAGS_DIR / "scripts" / "register_trino_silver.py"
    assert script_path.exists(), "register_trino_silver.py helper script not found"
    content = script_path.read_text(encoding="utf-8")
    parsed = ast.parse(content, filename=str(script_path))
    assert parsed is not None, "Failed to parse register_trino_silver.py"
