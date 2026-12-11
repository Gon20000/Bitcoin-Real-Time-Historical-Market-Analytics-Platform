"""Unit tests for Azure Cloud & ADLS Gen2 migration support."""

from __future__ import annotations

import ast
import hashlib
import importlib
import importlib.util
import io
import os
import sys
import types
import zipfile
from pathlib import Path

import pendulum
import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
SPARK_JOBS_DIR = REPO_ROOT / "spark-jobs"
SCRIPTS_DIR = REPO_ROOT / "airflow" / "dags" / "scripts"
for path in (SPARK_JOBS_DIR, SCRIPTS_DIR):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

storage_config = importlib.import_module("storage_config")
adls_storage = importlib.import_module("adls_storage")
extract = importlib.import_module("binance_historical_extract")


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


class _FakeFileSystemClient:
    def __init__(self) -> None:
        self.files: dict[str, bytes] = {}
        self.deleted: list[str] = []

    def get_file_client(self, path: str) -> _FakeFileClient:
        return _FakeFileClient(self, path.lstrip("/"))

    def get_paths(self, path: str, recursive: bool = False):
        prefix = path.strip("/")
        prefix_slash = f"{prefix}/" if prefix else ""
        items = []
        for key in sorted(self.files):
            if not key.startswith(prefix_slash):
                continue
            remainder = key[len(prefix_slash) :]
            if not recursive and "/" in remainder:
                continue
            items.append(types.SimpleNamespace(name=key, is_directory=False))
        return items


class _FakeFileClient:
    def __init__(self, fs: _FakeFileSystemClient, path: str) -> None:
        self._fs = fs
        self._path = path

    def get_file_properties(self):
        if self._path not in self._fs.files:
            err = RuntimeError("Not found")
            err.status_code = 404
            raise err
        return types.SimpleNamespace(size=len(self._fs.files[self._path]))

    def upload_data(self, stream, overwrite: bool = True) -> None:
        self._fs.files[self._path] = stream.read()

    def delete_file(self) -> None:
        self._fs.files.pop(self._path, None)
        self._fs.deleted.append(self._path)


class _FakeResponse:
    def __init__(self, payload: bytes) -> None:
        self._stream = io.BytesIO(payload)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self._stream.close()

    def read(self, size: int = -1) -> bytes:
        return self._stream.read(size)


def _make_zip_bytes(filename: str, content: bytes) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(filename, content)
    return buf.getvalue()


def _set_adls_shared_key_env(monkeypatch) -> None:
    monkeypatch.setenv("STORAGE_BACKEND", "adls")
    monkeypatch.setenv("AZURE_STORAGE_ACCOUNT", "stbtcprod")
    monkeypatch.setenv("AZURE_STORAGE_CONTAINER", "datalake")
    monkeypatch.setenv("AZURE_STORAGE_AUTH_TYPE", "shared_key")
    monkeypatch.setenv("AZURE_STORAGE_KEY", "fake-storage-key==")


def test_spark_storage_config_local_defaults(monkeypatch):
    monkeypatch.delenv("STORAGE_BACKEND", raising=False)
    monkeypatch.delenv("SILVER_OUTPUT_PATH", raising=False)
    monkeypatch.delenv("OUTPUT_DIR", raising=False)
    monkeypatch.delenv("CHECKPOINT_DIR", raising=False)

    assert storage_config.get_storage_backend() == "local"
    assert storage_config.is_adls_backend() is False
    assert (
        storage_config.resolve_silver_output_path()
        == storage_config.DEFAULT_LOCAL_SILVER_DIR
    )
    assert (
        storage_config.resolve_checkpoint_dir()
        == storage_config.DEFAULT_LOCAL_CHECKPOINT_DIR
    )
    assert storage_config.get_hadoop_azure_configs() == {}


def test_spark_storage_config_adls_shared_key_and_oauth(monkeypatch):
    _set_adls_shared_key_env(monkeypatch)
    monkeypatch.delenv("SILVER_OUTPUT_PATH", raising=False)
    monkeypatch.delenv("OUTPUT_DIR", raising=False)
    monkeypatch.delenv("CHECKPOINT_DIR", raising=False)

    assert (
        storage_config.resolve_silver_output_path()
        == "abfss://datalake@stbtcprod.dfs.core.windows.net/silver/stg_binance_klines_1s"
    )
    assert (
        storage_config.resolve_checkpoint_dir()
        == "abfss://datalake@stbtcprod.dfs.core.windows.net/checkpoints/streaming_silver_merge"
    )

    shared_cfg = storage_config.get_hadoop_azure_configs()
    assert (
        shared_cfg[
            "spark.hadoop.fs.azure.account.auth.type.stbtcprod.dfs.core.windows.net"
        ]
        == "SharedKey"
    )
    assert (
        shared_cfg["spark.hadoop.fs.azure.account.key.stbtcprod.dfs.core.windows.net"]
        == "fake-storage-key=="
    )
    assert "spark.delta.logStore.class" not in shared_cfg

    monkeypatch.setenv("AZURE_STORAGE_AUTH_TYPE", "oauth")
    monkeypatch.setenv("AZURE_TENANT_ID", "tenant-123")
    monkeypatch.setenv("AZURE_CLIENT_ID", "client-456")
    monkeypatch.setenv("AZURE_CLIENT_SECRET", "secret-789")
    oauth_cfg = storage_config.get_hadoop_azure_configs()
    assert (
        oauth_cfg[
            "spark.hadoop.fs.azure.account.auth.type.stbtcprod.dfs.core.windows.net"
        ]
        == "OAuth"
    )
    assert (
        oauth_cfg[
            "spark.hadoop.fs.azure.account.oauth2.client.id.stbtcprod.dfs.core.windows.net"
        ]
        == "client-456"
    )
    assert (
        oauth_cfg[
            "spark.hadoop.fs.azure.account.oauth2.client.endpoint.stbtcprod.dfs.core.windows.net"
        ]
        == "https://login.microsoftonline.com/tenant-123/oauth2/token"
    )


def test_spark_storage_config_validates_missing_credentials(monkeypatch):
    monkeypatch.setenv("STORAGE_BACKEND", "adls")
    monkeypatch.setenv("AZURE_STORAGE_ACCOUNT", "stbtcprod")
    monkeypatch.setenv("AZURE_STORAGE_CONTAINER", "datalake")
    monkeypatch.setenv("AZURE_STORAGE_AUTH_TYPE", "shared_key")
    monkeypatch.delenv("AZURE_STORAGE_KEY", raising=False)

    with pytest.raises(ValueError, match="AZURE_STORAGE_KEY"):
        storage_config.get_hadoop_azure_configs()


def test_spark_storage_config_apply_configs_to_builder(monkeypatch):
    _set_adls_shared_key_env(monkeypatch)
    applied: dict[str, str] = {}

    class _FakeBuilder:
        def config(self, key: str, value: str):
            applied[key] = value
            return self

    storage_config.apply_storage_configs(_FakeBuilder())
    assert (
        applied["spark.hadoop.fs.abfss.impl"]
        == "org.apache.hadoop.fs.azurebfs.SecureAzureBlobFileSystem"
    )
    assert (
        applied["spark.hadoop.fs.azure.account.key.stbtcprod.dfs.core.windows.net"]
        == "fake-storage-key=="
    )


def test_verify_adls_connection_syntax_and_guard(monkeypatch):
    probe_file = SPARK_JOBS_DIR / "verify_adls_connection.py"
    assert probe_file.is_file()
    ast.parse(probe_file.read_text(encoding="utf-8"))

    # Load with lightweight pyspark stubs if pyspark isn't installed locally
    try:
        import pyspark.sql  # noqa: F401

        stubs = {}
    except ModuleNotFoundError:
        pyspark_mod = types.ModuleType("pyspark")
        pyspark_sql_mod = types.ModuleType("pyspark.sql")
        pyspark_sql_mod.SparkSession = type("SparkSession", (), {})
        pyspark_types_mod = types.ModuleType("pyspark.sql.types")
        pyspark_types_mod.StructType = lambda fields=None: fields
        pyspark_types_mod.StructField = lambda *a, **kw: None
        pyspark_types_mod.TimestampType = lambda: None
        pyspark_types_mod.DecimalType = lambda *a: None
        stubs = {
            "pyspark": pyspark_mod,
            "pyspark.sql": pyspark_sql_mod,
            "pyspark.sql.types": pyspark_types_mod,
        }

    probe_mod = _load_module_with_stubs(
        "verify_adls_connection_under_test", probe_file, stubs
    )
    monkeypatch.setenv("STORAGE_BACKEND", "local")
    with pytest.raises(RuntimeError, match="STORAGE_BACKEND must be set to 'adls'"):
        probe_mod.resolve_probe_path(None)
    with pytest.raises(ValueError, match="must be an abfs:// or abfss:// URI"):
        probe_mod.resolve_probe_path("/local/path")
    assert (
        probe_mod.resolve_probe_path("abfss://datalake@acct.dfs.core.windows.net/p/")
        == "abfss://datalake@acct.dfs.core.windows.net/p"
    )


def test_airflow_adls_storage_helpers_and_client(monkeypatch, tmp_path):
    _set_adls_shared_key_env(monkeypatch)
    assert (
        adls_storage.resolve_bronze_uri()
        == "abfss://datalake@stbtcprod.dfs.core.windows.net/bronze/historical"
    )
    assert (
        adls_storage.resolve_silver_uri()
        == "abfss://datalake@stbtcprod.dfs.core.windows.net/silver/stg_binance_klines_1s"
    )
    assert (
        adls_storage.resolve_silver_schema_location()
        == "abfss://datalake@stbtcprod.dfs.core.windows.net/silver"
    )
    assert (
        adls_storage.resolve_gold_schema_location()
        == "abfss://datalake@stbtcprod.dfs.core.windows.net/gold"
    )
    assert (
        adls_storage.get_spark_packages("io.delta:delta-spark_2.12:3.1.0")
        == "io.delta:delta-spark_2.12:3.1.0,org.apache.hadoop:hadoop-azure:3.3.4"
    )
    assert (
        adls_storage.extract_relative_path_from_abfs(
            "abfss://datalake@stbtcprod.dfs.core.windows.net/silver/stg_binance_klines_1s"
        )
        == "silver/stg_binance_klines_1s"
    )

    fs = _FakeFileSystemClient()
    client = adls_storage.ADLSClient(
        file_system_client=fs,
        account_name="stbtcprod",
        container_name="datalake",
    )
    local_csv = tmp_path / "sample.csv"
    local_csv.write_text("1,2,3\n", encoding="utf-8")

    uri = client.upload_file(local_csv, "bronze/historical/sample.csv")
    assert (
        uri
        == "abfss://datalake@stbtcprod.dfs.core.windows.net/bronze/historical/sample.csv"
    )
    assert client.file_exists_nonempty("bronze/historical/sample.csv") is True
    assert client.file_exists_nonempty("bronze/historical/missing.csv") is False
    assert client.delta_log_exists("silver/stg_binance_klines_1s") is False

    fs.files["silver/stg_binance_klines_1s/_delta_log/00000.json"] = b"{}"
    assert (
        client.delta_log_exists(
            "abfss://datalake@stbtcprod.dfs.core.windows.net/silver/stg_binance_klines_1s"
        )
        is True
    )


def test_binance_extract_adls_upload_skip_and_cleanup(monkeypatch, tmp_path):
    _set_adls_shared_key_env(monkeypatch)
    monkeypatch.setenv("KEEP_LOCAL_BRONZE_COPY", "false")

    fs = _FakeFileSystemClient()
    fs.files["bronze/historical/BTCUSDT-1s-2026-10-01.csv"] = b"daily1\n"
    fs.files["bronze/historical/BTCUSDT-1s-2026-10-02.csv"] = b"daily2\n"
    client = adls_storage.ADLSClient(
        file_system_client=fs,
        account_name="stbtcprod",
        container_name="datalake",
    )

    archive_bytes = _make_zip_bytes("BTCUSDT-1s-2026-10.csv", b"monthly\n")
    checksum = hashlib.sha256(archive_bytes).hexdigest()
    url = "https://data.binance.vision/data/spot/monthly/klines/BTCUSDT/1s/BTCUSDT-1s-2026-10.zip"

    def fake_urlopen(req_url, timeout):
        if str(req_url).endswith(".CHECKSUM"):
            return _FakeResponse(f"{checksum}  BTCUSDT-1s-2026-10.zip\n".encode())
        return _FakeResponse(archive_bytes)

    # 1. Upload monthly CSV to ADLS, prune local staging copy, and delete superseded ADLS dailies
    extract.download_archive(
        url,
        "BTCUSDT-1s-2026-10.zip",
        "BTCUSDT-1s-2026-10.csv",
        data_dir=tmp_path,
        urlopen_fn=fake_urlopen,
        adls_client=client,
    )
    assert fs.files["bronze/historical/BTCUSDT-1s-2026-10.csv"] == b"monthly\n"
    assert "bronze/historical/BTCUSDT-1s-2026-10-01.csv" not in fs.files
    assert "bronze/historical/BTCUSDT-1s-2026-10-02.csv" not in fs.files
    assert not (tmp_path / "BTCUSDT-1s-2026-10.csv").exists()
    assert not (tmp_path / "BTCUSDT-1s-2026-10.zip").exists()

    # 2. Second call skips network because monthly CSV is already in ADLS
    extract.download_archive(
        url,
        "BTCUSDT-1s-2026-10.zip",
        "BTCUSDT-1s-2026-10.csv",
        data_dir=tmp_path,
        urlopen_fn=lambda *a, **kw: pytest.fail("Network must not be called"),
        adls_client=client,
    )

    # 3. _needs_processing respects ADLS presence
    fixed_today = pendulum.datetime(2026, 11, 20, tz="UTC")
    pending = extract.generate_file_list(
        {"params": {"start_date": "2026-10-01", "end_date": "2026-10-31"}},
        data_dir=tmp_path,
        now_fn=lambda tz: fixed_today,
        adls_client=client,
    )
    assert pending == []


def test_daily_dag_adls_spark_submit_and_no_secret_leak(monkeypatch):
    _set_adls_shared_key_env(monkeypatch)
    monkeypatch.setenv("SPARK_SUBMIT_BIN", sys.executable)
    monkeypatch.delenv("SILVER_OUTPUT_PATH", raising=False)
    monkeypatch.delenv("OUTPUT_DIR", raising=False)

    try:
        from airflow.operators.bash import BashOperator  # noqa: F401

        stubs = {}
    except ModuleNotFoundError:

        class _StubParam:
            def __init__(self, default=None, **kwargs):
                self.value = default

        class _StubOutput:
            def __init__(self, task_id: str):
                self.task_id = task_id

        class _StubOperator:
            def __init__(self, task_id: str, **kwargs):
                self.task_id = task_id
                self.output = _StubOutput(task_id)

            def __rshift__(self, other):
                return other

            def __rrshift__(self, other):
                return self

            @classmethod
            def partial(cls, task_id: str, **kwargs):
                return types.SimpleNamespace(
                    expand=lambda **kw: _StubOperator(task_id, **kwargs)
                )

        class _StubDAG:
            def __init__(self, *a, **kw):
                pass

            def __enter__(self):
                return self

            def __exit__(self, *a):
                pass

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

    # Force Cosmos ImportError fallback so unit test stays isolated from Docker paths/DB.
    stubs["cosmos"] = types.ModuleType("cosmos")

    daily_dag = _load_module_with_stubs(
        "daily_dag_adls_under_test",
        REPO_ROOT / "airflow" / "dags" / "daily_btc_batch_and_dbt.py",
        stubs,
    )
    cmd = daily_dag._spark_submit_command(
        input_files=[
            "abfss://datalake@stbtcprod.dfs.core.windows.net/bronze/historical/BTCUSDT-1s-2026-11-01.csv"
        ]
    )
    assert "io.delta:delta-spark_2.12:3.1.0,org.apache.hadoop:hadoop-azure:3.3.4" in cmd
    assert "--output-path" in cmd
    assert (
        "abfss://datalake@stbtcprod.dfs.core.windows.net/silver/stg_binance_klines_1s"
        in cmd
    )
    assert all("fake-storage-key==" not in token for token in cmd)


def test_register_trino_silver_adls_creates_schema_locations(monkeypatch):
    _set_adls_shared_key_env(monkeypatch)
    monkeypatch.delenv("SILVER_TABLE_LOCATION", raising=False)
    monkeypatch.delenv("OUTPUT_DIR", raising=False)

    executed_sql: list[str] = []

    class _FakeCursor:
        def execute(self, sql: str) -> None:
            executed_sql.append(sql)

        def fetchall(self):
            if executed_sql and executed_sql[-1].startswith("SHOW TABLES"):
                return []
            return []

        def close(self) -> None:
            pass

    class _FakeConn:
        def cursor(self):
            return _FakeCursor()

        def close(self) -> None:
            pass

    trino_mod = types.ModuleType("trino")
    trino_mod.dbapi = types.SimpleNamespace(connect=lambda **kw: _FakeConn())
    reg_mod = _load_module_with_stubs(
        "register_trino_silver_under_test",
        SCRIPTS_DIR / "register_trino_silver.py",
        {"trino": trino_mod},
    )
    reg_mod.main()

    assert (
        "CREATE SCHEMA IF NOT EXISTS delta.silver "
        "WITH (location = 'abfss://datalake@stbtcprod.dfs.core.windows.net/silver')"
        in executed_sql
    )
    assert (
        "CREATE SCHEMA IF NOT EXISTS delta.gold "
        "WITH (location = 'abfss://datalake@stbtcprod.dfs.core.windows.net/gold')"
        in executed_sql
    )
    assert any(
        "table_location => 'abfss://datalake@stbtcprod.dfs.core.windows.net/silver/stg_binance_klines_1s'"
        in sql
        for sql in executed_sql
    )


def test_streaming_dag_verify_silver_delta_ready_adls(monkeypatch):
    _set_adls_shared_key_env(monkeypatch)

    try:
        from airflow.operators.bash import BashOperator  # noqa: F401

        stubs = {}
    except ModuleNotFoundError:

        class _StubOperator:
            def __init__(self, task_id: str, **kwargs):
                self.task_id = task_id

            def __rshift__(self, other):
                return other

        class _StubDAG:
            def __init__(self, *a, **kw):
                pass

            def __enter__(self):
                return self

            def __exit__(self, *a):
                pass

        airflow_mod = types.ModuleType("airflow")
        airflow_mod.DAG = _StubDAG
        ops_mod = types.ModuleType("airflow.operators")
        bash_mod = types.ModuleType("airflow.operators.bash")
        bash_mod.BashOperator = _StubOperator
        empty_mod = types.ModuleType("airflow.operators.empty")
        empty_mod.EmptyOperator = _StubOperator
        py_mod = types.ModuleType("airflow.operators.python")
        py_mod.PythonOperator = _StubOperator
        stubs = {
            "airflow": airflow_mod,
            "airflow.operators": ops_mod,
            "airflow.operators.bash": bash_mod,
            "airflow.operators.empty": empty_mod,
            "airflow.operators.python": py_mod,
        }

    streaming_dag = _load_module_with_stubs(
        "streaming_dag_adls_under_test",
        REPO_ROOT / "airflow" / "dags" / "streaming_btc_incremental_dbt.py",
        stubs,
    )

    fs = _FakeFileSystemClient()
    fake_client = adls_storage.ADLSClient(
        file_system_client=fs,
        account_name="stbtcprod",
        container_name="datalake",
    )
    monkeypatch.setattr(streaming_dag._adls, "ADLSClient", lambda: fake_client)

    with pytest.raises(FileNotFoundError, match="_delta_log"):
        streaming_dag.verify_silver_delta_ready()

    fs.files["silver/stg_binance_klines_1s/_delta_log/00000.json"] = b"{}"
    streaming_dag.verify_silver_delta_ready()


def test_trino_entrypoint_lf_and_env_example_contract():
    entrypoint = REPO_ROOT / "trino" / "entrypoint.sh"
    assert entrypoint.is_file()
    raw = entrypoint.read_bytes()
    assert b"\r" not in raw, "trino/entrypoint.sh must use LF line endings"
    text = raw.decode("utf-8")
    assert "fs.native-azure.enabled=true" in text
    assert "azure.auth-type=ACCESS_KEY" in text
    assert r"azure.access-key=\${ENV:AZURE_STORAGE_KEY}" in text

    env_example = (REPO_ROOT / ".env.example").read_text(encoding="utf-8")
    env_map = {}
    for line in env_example.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        env_map[k] = v

    assert env_map["STORAGE_BACKEND"] == "local"
    assert len(env_map["KAFKA_CLUSTER_ID"]) == 22
    assert env_map["AZURE_STORAGE_KEY"] == ""
    assert env_map["AZURE_CLIENT_SECRET"] == ""
    assert os.path.isfile(REPO_ROOT / "docs" / "azure_deployment_guide.md")
