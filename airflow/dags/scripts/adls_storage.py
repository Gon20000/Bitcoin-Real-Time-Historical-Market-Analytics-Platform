"""Azure Data Lake Storage Gen2 (ADLS Gen2) helpers for Airflow DAGs and scripts."""

from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

logger = logging.getLogger(__name__)

HADOOP_AZURE_PACKAGE = "org.apache.hadoop:hadoop-azure:3.3.4"
DEFAULT_LOCAL_BRONZE_DIR = "/opt/spark/data/bronze/historical"
DEFAULT_LOCAL_SILVER_SCHEMA_DIR = "/opt/spark/data/silver"
DEFAULT_LOCAL_GOLD_SCHEMA_DIR = "/opt/spark/data/gold"
DEFAULT_LOCAL_SILVER_DIR = "/opt/spark/data/silver/stg_binance_klines_1s"
DEFAULT_DFS_SUFFIX = "dfs.core.windows.net"
DEFAULT_BRONZE_PREFIX = "bronze/historical"

_VALID_BACKENDS = {"local", "adls"}


def get_storage_backend() -> str:
    """Return the configured storage backend ('local' or 'adls')."""
    backend = os.getenv("STORAGE_BACKEND", "local").strip().lower() or "local"
    if backend not in _VALID_BACKENDS:
        raise ValueError(
            f"Unsupported STORAGE_BACKEND '{backend}'. Expected one of: local, adls."
        )
    return backend


def is_adls_enabled() -> bool:
    """Return True when STORAGE_BACKEND is configured for ADLS Gen2."""
    return get_storage_backend() == "adls"


def is_abfs_uri(path: str | None) -> bool:
    """Return True if path uses an abfs:// or abfss:// URI scheme."""
    if not path:
        return False
    lowered = path.strip().lower()
    return lowered.startswith(("abfss://", "abfs://"))


def _require_env(name: str) -> str:
    """Fetch a required non-empty environment variable or raise a clear ValueError."""
    value = os.getenv(name, "").strip()
    if not value:
        raise ValueError(
            f"Missing required environment variable '{name}' for ADLS Gen2 storage."
        )
    return value


def _get_dfs_suffix() -> str:
    """Return the Azure DFS endpoint suffix (default: dfs.core.windows.net)."""
    return (
        os.getenv("AZURE_DFS_ENDPOINT_SUFFIX", DEFAULT_DFS_SUFFIX).strip()
        or DEFAULT_DFS_SUFFIX
    )


def get_bronze_prefix() -> str:
    """Return the container-relative prefix for Bronze historical CSV files."""
    prefix = os.getenv("ADLS_BRONZE_PREFIX", DEFAULT_BRONZE_PREFIX).strip().strip("/")
    return prefix or DEFAULT_BRONZE_PREFIX


def build_adls_uri(relative_path: str = "") -> str:
    """Build an abfss:// URI targeting the configured ADLS Gen2 container."""
    account = _require_env("AZURE_STORAGE_ACCOUNT")
    container = _require_env("AZURE_STORAGE_CONTAINER")
    suffix = _get_dfs_suffix()
    cleaned = relative_path.strip().lstrip("/")
    base = f"abfss://{container}@{account}.{suffix}"
    return f"{base}/{cleaned}" if cleaned else base


def resolve_bronze_uri() -> str:
    """Resolve the Bronze historical directory (local path or abfss:// URI)."""
    if is_adls_enabled():
        return build_adls_uri(get_bronze_prefix())
    return os.getenv("HISTORICAL_DATA_DIR", "").strip() or DEFAULT_LOCAL_BRONZE_DIR


def resolve_silver_uri() -> str:
    """Resolve the Silver Delta table location for local or ADLS Gen2 storage."""
    explicit = (
        os.getenv("SILVER_TABLE_LOCATION", "").strip()
        or os.getenv("SILVER_DELTA_DIR", "").strip()
        or os.getenv("SILVER_OUTPUT_PATH", "").strip()
        or os.getenv("OUTPUT_DIR", "").strip()
    )
    if explicit:
        return explicit
    if is_adls_enabled():
        return build_adls_uri("silver/stg_binance_klines_1s")
    return DEFAULT_LOCAL_SILVER_DIR


def resolve_silver_schema_location() -> str:
    """Return explicit, ADLS, or local default Trino schema location for Silver."""
    explicit = os.getenv("SILVER_SCHEMA_LOCATION", "").strip()
    if explicit:
        return explicit
    if is_adls_enabled():
        return build_adls_uri("silver")
    return DEFAULT_LOCAL_SILVER_SCHEMA_DIR


def resolve_gold_schema_location() -> str:
    """Return explicit, ADLS, or local default Trino schema location for Gold."""
    explicit = os.getenv("GOLD_SCHEMA_LOCATION", "").strip()
    if explicit:
        return explicit
    if is_adls_enabled():
        return build_adls_uri("gold")
    return DEFAULT_LOCAL_GOLD_SCHEMA_DIR


def get_spark_packages(base_packages: str, *, paths: list[str] | None = None) -> str:
    """Append hadoop-azure package when ADLS backend or abfs:// paths are active."""
    uses_abfs = any(is_abfs_uri(path) for path in (paths or []))
    if not (is_adls_enabled() or uses_abfs):
        return base_packages
    packages = [pkg.strip() for pkg in base_packages.split(",") if pkg.strip()]
    if HADOOP_AZURE_PACKAGE not in packages:
        packages.append(HADOOP_AZURE_PACKAGE)
    return ",".join(packages)


def extract_relative_path_from_abfs(uri_or_path: str) -> str:
    """Extract the container-relative path from an abfs(s):// URI or relative path."""
    if not is_abfs_uri(uri_or_path):
        return uri_or_path.strip().lstrip("/")
    parsed = urlparse(uri_or_path.strip())
    return parsed.path.lstrip("/")


def should_keep_local_bronze_copy() -> bool:
    """Return True if local staging Bronze CSVs should be retained after ADLS upload."""
    return os.getenv("KEEP_LOCAL_BRONZE_COPY", "false").strip().lower() == "true"


class ADLSClient:
    """Thin ADLS Gen2 DataLake client supporting SharedKey and OAuth credentials."""

    def __init__(
        self,
        *,
        file_system_client: Any = None,
        account_name: str | None = None,
        container_name: str | None = None,
    ) -> None:
        self._account = account_name or (
            os.getenv("AZURE_STORAGE_ACCOUNT", "").strip()
            if file_system_client is not None
            else _require_env("AZURE_STORAGE_ACCOUNT")
        )
        self._container = container_name or (
            os.getenv("AZURE_STORAGE_CONTAINER", "").strip()
            if file_system_client is not None
            else _require_env("AZURE_STORAGE_CONTAINER")
        )
        self._suffix = _get_dfs_suffix()
        if file_system_client is not None:
            self._fs_client = file_system_client
        else:
            self._fs_client = self._build_file_system_client()

    def _build_file_system_client(self) -> Any:
        from azure.storage.filedatalake import DataLakeServiceClient

        account_url = f"https://{self._account}.{self._suffix}"
        auth_type = (
            os.getenv("AZURE_STORAGE_AUTH_TYPE", "shared_key").strip().lower()
            or "shared_key"
        )
        if auth_type in {"shared_key", "access_key"}:
            credential: Any = _require_env("AZURE_STORAGE_KEY")
        elif auth_type == "oauth":
            from azure.identity import ClientSecretCredential

            credential = ClientSecretCredential(
                tenant_id=_require_env("AZURE_TENANT_ID"),
                client_id=_require_env("AZURE_CLIENT_ID"),
                client_secret=_require_env("AZURE_CLIENT_SECRET"),
            )
        else:
            raise ValueError(
                f"Unsupported AZURE_STORAGE_AUTH_TYPE '{auth_type}'. "
                "Expected 'shared_key' (or 'access_key') or 'oauth'."
            )

        service_client = DataLakeServiceClient(
            account_url=account_url,
            credential=credential,
        )
        return service_client.get_file_system_client(file_system=self._container)

    def to_abfss_uri(self, remote_path: str) -> str:
        """Convert a container-relative path into an abfss:// URI."""
        cleaned = extract_relative_path_from_abfs(remote_path)
        base = f"abfss://{self._container}@{self._account}.{self._suffix}"
        return f"{base}/{cleaned}" if cleaned else base

    def file_exists_nonempty(self, remote_path: str) -> bool:
        """Return True if remote_path exists in ADLS Gen2 and has size > 0."""
        rel_path = extract_relative_path_from_abfs(remote_path)
        file_client = self._fs_client.get_file_client(rel_path)
        try:
            props = file_client.get_file_properties()
        except Exception as exc:
            status_code = getattr(exc, "status_code", None)
            if status_code == 404 or type(exc).__name__ == "ResourceNotFoundError":
                return False
            raise
        size = getattr(props, "size", None)
        if size is None and isinstance(props, dict):
            size = props.get("size", 0)
        return bool(size and int(size) > 0)

    def upload_file(self, local_path: Path, remote_path: str) -> str:
        """Upload a local file to ADLS Gen2 (overwriting existing) and return its URI."""
        rel_path = extract_relative_path_from_abfs(remote_path)
        file_client = self._fs_client.get_file_client(rel_path)
        with local_path.open("rb") as handle:
            file_client.upload_data(handle, overwrite=True)
        uri = self.to_abfss_uri(rel_path)
        logger.info("Uploaded %s to %s", local_path.name, uri)
        return uri

    def list_matching_prefix(
        self, remote_dir: str, prefix: str, suffix: str = ".csv"
    ) -> list[str]:
        """List non-directory filenames in remote_dir matching prefix and suffix."""
        rel_dir = extract_relative_path_from_abfs(remote_dir).strip("/")
        matches: list[str] = []
        try:
            paths = list(self._fs_client.get_paths(path=rel_dir, recursive=False))
        except Exception as exc:
            status_code = getattr(exc, "status_code", None)
            if status_code == 404 or type(exc).__name__ == "ResourceNotFoundError":
                return matches
            raise

        for item in paths:
            if getattr(item, "is_directory", False):
                continue
            item_name = str(getattr(item, "name", "")).lstrip("/")
            basename = item_name.rsplit("/", 1)[-1]
            if basename.startswith(prefix) and basename.endswith(suffix):
                matches.append(item_name)
        return matches

    def delete_matching_prefix(
        self, remote_dir: str, prefix: str, suffix: str = ".csv"
    ) -> list[str]:
        """Delete files in remote_dir matching prefix and suffix, returning deleted names."""
        deleted: list[str] = []
        for item_name in self.list_matching_prefix(remote_dir, prefix, suffix):
            self._fs_client.get_file_client(item_name).delete_file()
            basename = item_name.rsplit("/", 1)[-1]
            deleted.append(basename)
            logger.info("Deleted ADLS Gen2 file: %s", item_name)
        return deleted

    def delta_log_exists(self, silver_path: str) -> bool:
        """Return True when the Delta table _delta_log directory contains log files."""
        rel_silver = extract_relative_path_from_abfs(silver_path).strip("/")
        delta_log_dir = f"{rel_silver}/_delta_log" if rel_silver else "_delta_log"
        try:
            paths = list(self._fs_client.get_paths(path=delta_log_dir, recursive=False))
        except Exception as exc:
            status_code = getattr(exc, "status_code", None)
            if status_code == 404 or type(exc).__name__ == "ResourceNotFoundError":
                return False
            raise
        return any(not getattr(item, "is_directory", False) for item in paths)


def get_adls_client() -> ADLSClient | None:
    """Return an ADLSClient when STORAGE_BACKEND=adls, otherwise None."""
    if not is_adls_enabled():
        return None
    return ADLSClient()
