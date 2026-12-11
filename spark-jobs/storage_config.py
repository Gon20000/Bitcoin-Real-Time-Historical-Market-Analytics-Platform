"""Shared local and Azure Data Lake Storage Gen2 (ADLS Gen2) configuration for Spark jobs."""

from __future__ import annotations

import os
from typing import Any

HADOOP_AZURE_PACKAGE = "org.apache.hadoop:hadoop-azure:3.3.4"
DEFAULT_LOCAL_SILVER_DIR = "/opt/spark/data/silver/stg_binance_klines_1s"
DEFAULT_LOCAL_CHECKPOINT_DIR = "/opt/spark/checkpoints/streaming_silver_merge"
DEFAULT_DFS_SUFFIX = "dfs.core.windows.net"

_VALID_BACKENDS = {"local", "adls"}


def get_storage_backend() -> str:
    """Return the configured storage backend ('local' or 'adls')."""
    backend = os.getenv("STORAGE_BACKEND", "local").strip().lower() or "local"
    if backend not in _VALID_BACKENDS:
        raise ValueError(
            f"Unsupported STORAGE_BACKEND '{backend}'. Expected one of: local, adls."
        )
    return backend


def is_adls_backend() -> bool:
    """Return True when STORAGE_BACKEND is configured for ADLS Gen2."""
    return get_storage_backend() == "adls"


def is_abfs_uri(path: str | None) -> bool:
    """Return True if path uses an Azure Blob File System (abfs/abfss) scheme."""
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


def build_adls_uri(relative_path: str = "") -> str:
    """Build an abfss:// URI targeting the configured ADLS Gen2 container."""
    account = _require_env("AZURE_STORAGE_ACCOUNT")
    container = _require_env("AZURE_STORAGE_CONTAINER")
    suffix = _get_dfs_suffix()
    cleaned = relative_path.strip().lstrip("/")
    base = f"abfss://{container}@{account}.{suffix}"
    return f"{base}/{cleaned}" if cleaned else base


def resolve_silver_output_path() -> str:
    """Resolve the Silver Delta Lake output location for local or ADLS Gen2 storage."""
    explicit = (
        os.getenv("SILVER_OUTPUT_PATH", "").strip()
        or os.getenv("OUTPUT_DIR", "").strip()
    )
    if explicit:
        return explicit
    if is_adls_backend():
        return build_adls_uri("silver/stg_binance_klines_1s")
    return DEFAULT_LOCAL_SILVER_DIR


def resolve_checkpoint_dir() -> str:
    """Resolve the Spark Structured Streaming checkpoint location."""
    explicit = os.getenv("CHECKPOINT_DIR", "").strip()
    if explicit:
        return explicit
    if is_adls_backend():
        return build_adls_uri("checkpoints/streaming_silver_merge")
    return DEFAULT_LOCAL_CHECKPOINT_DIR


def get_hadoop_azure_configs(paths: list[str] | None = None) -> dict[str, str]:
    """Return Spark Hadoop configs needed for ADLS Gen2 (SharedKey or OAuth)."""
    uses_abfs_path = any(is_abfs_uri(p) for p in (paths or []))
    if not is_adls_backend() and not uses_abfs_path:
        return {}

    account = _require_env("AZURE_STORAGE_ACCOUNT")
    suffix = _get_dfs_suffix()
    host = f"{account}.{suffix}"
    auth_type = (
        os.getenv("AZURE_STORAGE_AUTH_TYPE", "shared_key").strip().lower()
        or "shared_key"
    )

    configs: dict[str, str] = {
        "spark.hadoop.fs.abfss.impl": "org.apache.hadoop.fs.azurebfs.SecureAzureBlobFileSystem",
        "spark.hadoop.fs.abfs.impl": "org.apache.hadoop.fs.azurebfs.AzureBlobFileSystem",
    }

    if auth_type in {"shared_key", "access_key"}:
        key = _require_env("AZURE_STORAGE_KEY")
        configs[f"spark.hadoop.fs.azure.account.auth.type.{host}"] = "SharedKey"
        configs[f"spark.hadoop.fs.azure.account.key.{host}"] = key
    elif auth_type == "oauth":
        tenant_id = _require_env("AZURE_TENANT_ID")
        client_id = _require_env("AZURE_CLIENT_ID")
        client_secret = _require_env("AZURE_CLIENT_SECRET")
        configs[f"spark.hadoop.fs.azure.account.auth.type.{host}"] = "OAuth"
        configs[f"spark.hadoop.fs.azure.account.oauth.provider.type.{host}"] = (
            "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider"
        )
        configs[f"spark.hadoop.fs.azure.account.oauth2.client.id.{host}"] = client_id
        configs[f"spark.hadoop.fs.azure.account.oauth2.client.secret.{host}"] = (
            client_secret
        )
        configs[f"spark.hadoop.fs.azure.account.oauth2.client.endpoint.{host}"] = (
            f"https://login.microsoftonline.com/{tenant_id}/oauth2/token"
        )
    else:
        raise ValueError(
            f"Unsupported AZURE_STORAGE_AUTH_TYPE '{auth_type}'. "
            "Expected 'shared_key' (or 'access_key') or 'oauth'."
        )

    return configs


def apply_storage_configs(builder: Any, paths: list[str] | None = None) -> Any:
    """Apply resolved Hadoop Azure configs to a SparkSession.Builder instance."""
    for key, value in get_hadoop_azure_configs(paths).items():
        builder = builder.config(key, value)
    return builder
