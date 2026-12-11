"""Unit tests for PR #27 hardening: intraday backfill, DAG conf, and Spark scaling."""

from __future__ import annotations

import importlib
import importlib.util
import io
import json
import sys
import types
from pathlib import Path
from urllib.error import HTTPError

import pendulum
import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPTS_DIR = REPO_ROOT / "airflow" / "dags" / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

extract = importlib.import_module("binance_historical_extract")


class _JsonResponse:
    def __init__(self, payload: object):
        self._stream = io.BytesIO(json.dumps(payload).encode("utf-8"))

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self._stream.close()

    def read(self, size: int = -1) -> bytes:
        return self._stream.read(size)


def _load_module_with_stubs(
    module_name: str, file_path: Path, stub_modules: dict[str, types.ModuleType]
):
    saved = {name: sys.modules.get(name) for name in stub_modules}
    for name, mod in stub_modules.items():
        sys.modules[name] = mod
    try:
        spec = importlib.util.spec_from_file_location(module_name, file_path)
        module = importlib.util.module_from_spec(spec)
        sys.modules[module_name] = module
        spec.loader.exec_module(module)
        return module
    finally:
        for name, prev in saved.items():
            if prev is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = prev


@pytest.fixture(scope="module")
def daily_dag_module():
    """Load daily_btc_batch_and_dbt.py with minimal Airflow stubs if Airflow is absent."""
    try:
        from airflow.operators.bash import BashOperator  # noqa: F401
        from airflow.operators.empty import EmptyOperator  # noqa: F401

        stubs: dict[str, types.ModuleType] = {}
    except ModuleNotFoundError:

        class _StubParam:
            def __init__(self, default=None, **kwargs):
                self.value = default
                self.kwargs = kwargs

        class _StubOutput:
            def __init__(self, task_id: str):
                self.task_id = task_id

        class _StubOperator:
            def __init__(self, task_id: str, **kwargs):
                self.task_id = task_id
                self.kwargs = kwargs
                self.output = _StubOutput(task_id)
                if _StubDAG.active_dag is not None:
                    _StubDAG.active_dag._tasks[task_id] = self

            def __rshift__(self, downstream):
                return downstream

            def __rrshift__(self, upstream):
                return self

            @classmethod
            def partial(cls, task_id: str, **kwargs):
                class _Builder:
                    def expand(self_b, **expand_kwargs):
                        return _StubOperator(task_id, **kwargs)

                return _Builder()

        class _StubDAG:
            active_dag = None

            def __init__(self, dag_id: str, **kwargs):
                self.dag_id = dag_id
                self._tasks: dict[str, object] = {}

            def __enter__(self):
                _StubDAG.active_dag = self
                return self

            def __exit__(self, exc_type, exc, tb):
                _StubDAG.active_dag = None

        airflow_mod = types.ModuleType("airflow")
        airflow_mod.DAG = _StubDAG
        models_mod = types.ModuleType("airflow.models")
        param_mod = types.ModuleType("airflow.models.param")
        param_mod.Param = _StubParam
        ops_mod = types.ModuleType("airflow.operators")
        bash_mod = types.ModuleType("airflow.operators.bash")
        bash_mod.BashOperator = _StubOperator
        empty_mod = types.ModuleType("airflow.operators.empty")
        empty_mod.EmptyOperator = _StubOperator
        py_mod = types.ModuleType("airflow.operators.python")
        py_mod.PythonOperator = _StubOperator
        py_mod.get_current_context = dict

        stubs = {
            "airflow": airflow_mod,
            "airflow.models": models_mod,
            "airflow.models.param": param_mod,
            "airflow.operators": ops_mod,
            "airflow.operators.bash": bash_mod,
            "airflow.operators.empty": empty_mod,
            "airflow.operators.python": py_mod,
        }

    return _load_module_with_stubs(
        "daily_btc_batch_and_dbt_under_test",
        REPO_ROOT / "airflow" / "dags" / "daily_btc_batch_and_dbt.py",
        stubs,
    )


@pytest.fixture(scope="module")
def spark_batch_module():
    """Load spark-jobs/batch_historical_ingest.py with Spark/Delta stubs if absent."""
    try:
        import delta.tables  # noqa: F401
        import pyspark.sql  # noqa: F401

        stubs: dict[str, types.ModuleType] = {}
    except ModuleNotFoundError:

        class _DummyType:
            def __init__(self, *args, **kwargs):
                pass

        class _DummyField:
            def __init__(self, name, data_type, nullable=True):
                self.name = name
                self.dataType = data_type
                self.nullable = nullable

        class _DummyStruct:
            def __init__(self, fields=None):
                self.fields = fields or []

        delta_mod = types.ModuleType("delta")
        delta_tables_mod = types.ModuleType("delta.tables")
        delta_tables_mod.DeltaTable = type("DeltaTable", (), {})

        pyspark_mod = types.ModuleType("pyspark")
        pyspark_mod.StorageLevel = types.SimpleNamespace(
            MEMORY_AND_DISK="MEMORY_AND_DISK"
        )
        pyspark_sql_mod = types.ModuleType("pyspark.sql")
        pyspark_sql_mod.DataFrame = type("DataFrame", (), {})
        pyspark_sql_mod.SparkSession = type("SparkSession", (), {})
        pyspark_fn_mod = types.ModuleType("pyspark.sql.functions")
        pyspark_types_mod = types.ModuleType("pyspark.sql.types")
        pyspark_types_mod.StructType = _DummyStruct
        pyspark_types_mod.StructField = _DummyField
        for type_name in (
            "LongType",
            "StringType",
            "TimestampType",
            "DecimalType",
            "BooleanType",
            "IntegerType",
        ):
            setattr(pyspark_types_mod, type_name, _DummyType)

        stubs = {
            "delta": delta_mod,
            "delta.tables": delta_tables_mod,
            "pyspark": pyspark_mod,
            "pyspark.sql": pyspark_sql_mod,
            "pyspark.sql.functions": pyspark_fn_mod,
            "pyspark.sql.types": pyspark_types_mod,
        }

    return _load_module_with_stubs(
        "batch_historical_ingest_under_test",
        REPO_ROOT / "spark-jobs" / "batch_historical_ingest.py",
        stubs,
    )


def test_extract_archive_partitions_handles_monthly_daily_and_intraday():
    archives = [
        {"csv_filename": "BTCUSDT-1s-2026-10.csv"},
        {"csv_filename": "BTCUSDT-1s-2026-11-01.csv"},
        {"csv_filename": "BTCUSDT-1s-2026-11-02.csv"},
        {"csv_filename": "BTCUSDT-1s-2026-11-02-intraday.csv"},
        {"csv_filename": "unrelated.csv"},
    ]
    assert extract.extract_archive_partitions(archives) == ["2026-10", "2026-11"]


def test_fetch_intraday_klines_csv_paginates_retries_and_filters_unclosed(tmp_path):
    now_utc = pendulum.datetime(2026, 11, 20, 0, 0, 5, tz="UTC")
    day_start_ms = int(now_utc.start_of("day").timestamp() * 1000)
    calls: list[str] = []
    sleeps: list[float] = []
    attempt_state = {"count": 0}

    closed_candle_1 = [
        day_start_ms,
        "90000.0",
        "90010.0",
        "89990.0",
        "90005.0",
        "1.5",
        day_start_ms + 999,
        "135000.0",
        10,
        "0.8",
        "72000.0",
        "0",
    ]
    closed_candle_2 = [
        day_start_ms + 1000,
        "90005.0",
        "90015.0",
        "90000.0",
        "90012.0",
        "2.0",
        day_start_ms + 1999,
        "180024.0",
        12,
        "1.1",
        "99013.2",
        "0",
    ]
    unclosed_candle = [
        day_start_ms + 5000,
        "90012.0",
        "90020.0",
        "90010.0",
        "90018.0",
        "0.5",
        day_start_ms + 5999,
        "45009.0",
        3,
        "0.2",
        "18003.6",
        "0",
    ]

    def fake_urlopen(request, timeout):
        calls.append(request.full_url)
        attempt_state["count"] += 1
        if attempt_state["count"] == 1:
            raise HTTPError(request.full_url, 429, "Too Many Requests", None, None)
        return _JsonResponse([closed_candle_1, closed_candle_2, unclosed_candle])

    csv_path = extract.fetch_intraday_klines_csv(
        data_dir=tmp_path,
        now_fn=lambda tz: now_utc,
        urlopen_fn=fake_urlopen,
        sleep_fn=sleeps.append,
    )

    assert csv_path == tmp_path / "BTCUSDT-1s-2026-11-20-intraday.csv"
    assert sleeps == [1.0]
    assert len(calls) == 2
    lines = csv_path.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 2
    assert lines[0].startswith(str(day_start_ms))
    assert lines[1].startswith(str(day_start_ms + 1000))
    assert not (tmp_path / f"{csv_path.name}.tmp").exists()


def test_fetch_intraday_klines_csv_returns_none_at_midnight(tmp_path):
    midnight = pendulum.datetime(2026, 11, 20, 0, 0, 0, tz="UTC")
    result = extract.fetch_intraday_klines_csv(
        data_dir=tmp_path,
        now_fn=lambda tz: midnight,
        urlopen_fn=lambda *args, **kwargs: pytest.fail("Should not query at midnight"),
    )
    assert result is None


def test_fetch_intraday_klines_csv_rejects_untrusted_host(tmp_path):
    with pytest.raises(ValueError, match="Invalid Binance API URL"):
        extract.fetch_intraday_klines_csv(
            data_dir=tmp_path,
            api_url="https://evil.example.com/api/v3/klines",
        )


def test_daily_dag_spark_submit_fails_fast_when_missing(monkeypatch, daily_dag_module):
    monkeypatch.setenv("SPARK_SUBMIT_BIN", "/nonexistent/spark-submit-binary")
    with pytest.raises(FileNotFoundError, match="spark-submit binary not found"):
        daily_dag_module._spark_submit_command()


def test_daily_dag_context_clamps_manual_default_and_preserves_triggered_conf(
    monkeypatch, daily_dag_module
):
    fixed_today = pendulum.datetime(2026, 11, 20, tz="UTC")
    monkeypatch.setattr(daily_dag_module.pendulum, "now", lambda tz=None: fixed_today)

    monkeypatch.setattr(
        daily_dag_module,
        "get_current_context",
        lambda: {
            "dag_run": types.SimpleNamespace(run_type="manual", conf={}),
            "params": {
                "start_date": "2017-08-17",
                "end_date": None,
                "initial_load": False,
            },
        },
    )
    clamped = daily_dag_module._context_with_run_conf()["params"]
    assert clamped["start_date"] == "2026-11-18"
    assert clamped["end_date"] == "2026-11-19"
    assert clamped["initial_load"] is False

    monkeypatch.setattr(
        daily_dag_module,
        "get_current_context",
        lambda: {
            "dag_run": types.SimpleNamespace(
                run_type="triggered",
                conf={
                    "start_date": "2026-11-01",
                    "end_date": "2026-11-03",
                    "initial_load": False,
                },
            ),
            "params": {
                "start_date": "2017-08-17",
                "end_date": None,
                "initial_load": False,
            },
        },
    )
    triggered = daily_dag_module._context_with_run_conf()["params"]
    assert triggered["start_date"] == "2026-11-01"
    assert triggered["end_date"] == "2026-11-03"
    assert triggered["initial_load"] is False


def test_spark_resolve_shuffle_partitions_scales_for_initial_and_daily(
    spark_batch_module,
):
    assert (
        spark_batch_module.resolve_shuffle_partitions(
            2, initial_load=False, configured=None
        )
        == 4
    )
    assert (
        spark_batch_module.resolve_shuffle_partitions(
            64, initial_load=False, configured=None
        )
        == 32
    )
    assert (
        spark_batch_module.resolve_shuffle_partitions(
            2, initial_load=True, configured=None
        )
        == 128
    )
    assert (
        spark_batch_module.resolve_shuffle_partitions(
            64, initial_load=True, configured=None
        )
        == 256
    )
    assert (
        spark_batch_module.resolve_shuffle_partitions(
            2, initial_load=True, configured="16"
        )
        == 16
    )


def test_spark_cli_validation_for_modes_and_maintenance(spark_batch_module):
    init_args = spark_batch_module.parse_args(["--initialize-empty-table"])
    spark_batch_module.validate_cli_args(init_args)

    maint_args = spark_batch_module.parse_args(
        ["--maintain-table", "--partitions", "2026-10", "2026-11"]
    )
    spark_batch_module.validate_cli_args(maint_args)

    with pytest.raises(ValueError, match="cannot be combined"):
        spark_batch_module.validate_cli_args(
            spark_batch_module.parse_args(
                ["--initialize-empty-table", "--maintain-table"]
            )
        )

    with pytest.raises(ValueError, match="can only be used with --maintain-table"):
        spark_batch_module.validate_cli_args(
            spark_batch_module.parse_args(
                ["--input-files", "a.csv", "--partitions", "2026-11"]
            )
        )

    with pytest.raises(ValueError, match="Expected YYYY-MM format"):
        spark_batch_module.validate_cli_args(
            spark_batch_module.parse_args(
                ["--maintain-table", "--partitions", "2026-13"]
            )
        )

    with pytest.raises(ValueError, match="--input-files is required"):
        spark_batch_module.validate_cli_args(spark_batch_module.parse_args([]))

    single_session_args = spark_batch_module.parse_args(
        [
            "--ensure-table",
            "--optimize-after-write",
            "--run-vacuum",
            "--input-files",
            "a.csv",
        ]
    )
    spark_batch_module.validate_cli_args(single_session_args)

    with pytest.raises(ValueError, match="--run-vacuum requires"):
        spark_batch_module.validate_cli_args(
            spark_batch_module.parse_args(["--run-vacuum", "--input-files", "a.csv"])
        )

    with pytest.raises(ValueError, match="cannot be combined with --initial-load"):
        spark_batch_module.validate_cli_args(
            spark_batch_module.parse_args(
                ["--initial-load", "--optimize-after-write", "--input-files", "a.csv"]
            )
        )


def test_spark_write_to_silver_delta_bounds_merge_condition_with_open_time(
    monkeypatch, spark_batch_module
):
    class _StubExpr:
        def __init__(self, name: str):
            self.name = name

        def isNotNull(self):
            return self

        def __and__(self, other):
            return self

        def alias(self, alias_name: str):
            return (self.name, alias_name)

    monkeypatch.setattr(
        spark_batch_module.F, "col", lambda name: _StubExpr(name), raising=False
    )
    monkeypatch.setattr(
        spark_batch_module.F,
        "min",
        lambda name: _StubExpr(f"min({name})"),
        raising=False,
    )
    monkeypatch.setattr(
        spark_batch_module.F,
        "max",
        lambda name: _StubExpr(f"max({name})"),
        raising=False,
    )
    monkeypatch.setattr(
        spark_batch_module.F,
        "date_format",
        lambda expr, fmt: _StubExpr(f"date_format({expr.name},{fmt})"),
        raising=False,
    )

    state = {"unpersisted": 0, "merge_calls": [], "executed": 0, "rows": []}

    class _StubQuery:
        def filter(self, _cond):
            return self

        def groupBy(self, *cols):
            assert cols == ("year", "month")
            return self

        def agg(self, *exprs):
            assert len(exprs) == 2
            return self

        def collect(self):
            return state["rows"]

    class _StubDataFrame(_StubQuery):
        def __init__(self):
            self.sparkSession = object()

        def persist(self, _level):
            return self

        def alias(self, name: str):
            return f"source:{name}"

        def unpersist(self):
            state["unpersisted"] += 1

    class _StubMergeBuilder:
        def whenMatchedUpdateAll(self, condition=None):
            return self

        def whenNotMatchedInsertAll(self):
            return self

        def execute(self):
            state["executed"] += 1

    class _StubTargetTable:
        def alias(self, name: str):
            assert name == "target"
            return self

        def merge(self, source, condition: str):
            state["merge_calls"].append((source, condition))
            return _StubMergeBuilder()

    monkeypatch.setattr(
        spark_batch_module.DeltaTable,
        "isDeltaTable",
        staticmethod(lambda s, p: True),
        raising=False,
    )
    monkeypatch.setattr(
        spark_batch_module.DeltaTable,
        "forPath",
        staticmethod(lambda s, p: _StubTargetTable()),
        raising=False,
    )
    monkeypatch.setattr(spark_batch_module, "validate_silver_schema", lambda s, p: None)

    df = _StubDataFrame()

    # Empty result skips merge and still unpersists
    assert (
        spark_batch_module.write_to_silver_delta(df, "abfss://lake@acct/silver") == []
    )
    assert state["merge_calls"] == []
    assert state["unpersisted"] == 1

    # Non-empty partitions add per-partition UTC open_time bounds to merge_condition
    state["rows"] = [
        {
            "year": 2026,
            "month": 12,
            "min_open_time": "2026-12-09 00:00:00.000000",
            "max_open_time": "2026-12-11 16:48:11.000000",
        },
        {
            "year": 2026,
            "month": 11,
            "min_open_time": "2026-11-30 00:00:00.000000",
            "max_open_time": "2026-11-30 23:59:59.000000",
        },
    ]
    touched = spark_batch_module.write_to_silver_delta(df, "abfss://lake@acct/silver")
    assert touched == [(2026, 11), (2026, 12)]
    assert state["executed"] == 1
    assert state["unpersisted"] == 2
    _, merge_condition = state["merge_calls"][0]
    assert (
        "(target.year = 2026 AND target.month = 11 "
        "AND target.open_time >= TIMESTAMP '2026-11-30 00:00:00.000000' "
        "AND target.open_time <= TIMESTAMP '2026-11-30 23:59:59.000000')"
    ) in merge_condition
    assert (
        "(target.year = 2026 AND target.month = 12 "
        "AND target.open_time >= TIMESTAMP '2026-12-09 00:00:00.000000' "
        "AND target.open_time <= TIMESTAMP '2026-12-11 16:48:11.000000')"
    ) in merge_condition


def test_daily_dag_vacuum_runs_weekly_or_when_forced(monkeypatch, daily_dag_module):
    sunday = pendulum.datetime(2026, 12, 6, tz="UTC")  # Sunday (weekday == 6)
    thursday = pendulum.datetime(2026, 12, 10, tz="UTC")  # Thursday

    monkeypatch.delenv("ENABLE_SILVER_VACUUM", raising=False)
    assert daily_dag_module._should_run_vacuum({}, now_fn=lambda tz: sunday) is True
    assert daily_dag_module._should_run_vacuum({}, now_fn=lambda tz: thursday) is False
    assert (
        daily_dag_module._should_run_vacuum(
            {"run_vacuum": True}, now_fn=lambda tz: thursday
        )
        is True
    )

    monkeypatch.setenv("ENABLE_SILVER_VACUUM", "true")
    assert daily_dag_module._should_run_vacuum({}, now_fn=lambda tz: thursday) is True

    monkeypatch.setenv("ENABLE_SILVER_VACUUM", "false")
    assert daily_dag_module._should_run_vacuum({}, now_fn=lambda tz: sunday) is False
    assert (
        daily_dag_module._should_run_vacuum(
            {"run_vacuum": True}, now_fn=lambda tz: sunday
        )
        is True
    )


def _load_register_trino_module(monkeypatch):
    trino_mod = types.ModuleType("trino")
    trino_mod.dbapi = types.SimpleNamespace(connect=lambda **kwargs: None)
    monkeypatch.setitem(sys.modules, "trino", trino_mod)
    return _load_module_with_stubs(
        "register_trino_silver_under_test",
        REPO_ROOT / "airflow" / "dags" / "scripts" / "register_trino_silver.py",
        {},
    )


def test_register_trino_silver_uses_standard_schema_locations(monkeypatch):
    register_mod = _load_register_trino_module(monkeypatch)
    executed_sql: list[str] = []

    class _FakeCursor:
        def execute(self, sql: str) -> None:
            executed_sql.append(sql)

        def fetchall(self):
            return []

        def close(self) -> None:
            pass

    class _FakeConn:
        def cursor(self):
            return _FakeCursor()

        def close(self) -> None:
            pass

    for env_key in (
        "TRINO_CATALOG",
        "TRINO_SILVER_SCHEMA",
        "TRINO_GOLD_SCHEMA",
        "SILVER_SCHEMA_LOCATION",
        "GOLD_SCHEMA_LOCATION",
        "SILVER_TABLE_NAME",
        "SILVER_TABLE_LOCATION",
        "OUTPUT_DIR",
    ):
        monkeypatch.delenv(env_key, raising=False)

    monkeypatch.setattr(register_mod.dbapi, "connect", lambda **kwargs: _FakeConn())
    register_mod.main()

    assert executed_sql[0] == (
        "CREATE SCHEMA IF NOT EXISTS delta.silver "
        "WITH (location = '/opt/spark/data/silver')"
    )
    assert executed_sql[1] == (
        "CREATE SCHEMA IF NOT EXISTS delta.gold "
        "WITH (location = '/opt/spark/data/gold')"
    )
    assert (
        "table_location => '/opt/spark/data/silver/stg_binance_klines_1s'"
        in (executed_sql[3])
    )


def test_register_trino_silver_supports_cloud_locations_and_rejects_quotes(
    monkeypatch,
):
    register_mod = _load_register_trino_module(monkeypatch)
    executed_sql: list[str] = []

    class _FakeCursor:
        def execute(self, sql: str) -> None:
            executed_sql.append(sql)

        def fetchall(self):
            return [("binance_klines_1s",)]

        def close(self) -> None:
            pass

    class _FakeConn:
        def cursor(self):
            return _FakeCursor()

        def close(self) -> None:
            pass

    monkeypatch.setenv(
        "SILVER_SCHEMA_LOCATION", "abfss://lake@acct.dfs.core.windows.net/silver"
    )
    monkeypatch.setenv(
        "GOLD_SCHEMA_LOCATION", "abfss://lake@acct.dfs.core.windows.net/gold"
    )
    monkeypatch.setattr(register_mod.dbapi, "connect", lambda **kwargs: _FakeConn())
    register_mod.main()

    assert executed_sql[0] == (
        "CREATE SCHEMA IF NOT EXISTS delta.silver "
        "WITH (location = 'abfss://lake@acct.dfs.core.windows.net/silver')"
    )
    assert executed_sql[1] == (
        "CREATE SCHEMA IF NOT EXISTS delta.gold "
        "WITH (location = 'abfss://lake@acct.dfs.core.windows.net/gold')"
    )

    monkeypatch.setenv("GOLD_SCHEMA_LOCATION", "/opt/spark/data/gold'; DROP SCHEMA x")
    with pytest.raises(SystemExit) as exc_info:
        register_mod.main()
    assert exc_info.value.code == 1
