"""Smoke test verifying Spark + Delta Lake connectivity to Azure ADLS Gen2."""

from __future__ import annotations

import argparse
import importlib
import sys
import uuid
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

from pyspark.sql import SparkSession  # pyright: ignore[reportMissingImports]
from pyspark.sql import types as T  # pyright: ignore[reportMissingImports]

_SPARK_JOBS_DIR = str(Path(__file__).resolve().parent)
if _SPARK_JOBS_DIR not in sys.path:
    sys.path.insert(0, _SPARK_JOBS_DIR)

storage_config = importlib.import_module("storage_config")

EXPECTED_PRICE = Decimal("100000.12345678")
PROBE_SCHEMA = T.StructType(
    [
        T.StructField("open_time", T.TimestampType(), nullable=False),
        T.StructField("close_price", T.DecimalType(18, 8), nullable=False),
    ]
)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse optional explicit abfss:// probe path."""
    parser = argparse.ArgumentParser(
        description="Verify Spark Delta read/write access against ADLS Gen2."
    )
    parser.add_argument(
        "--probe-path",
        default=None,
        help="Optional explicit abfss:// Delta directory to test and delete.",
    )
    return parser.parse_args(argv)


def resolve_probe_path(explicit_probe_path: str | None) -> str:
    """Resolve and validate the ADLS Gen2 probe URI."""
    if explicit_probe_path:
        if not storage_config.is_abfs_uri(explicit_probe_path):
            raise ValueError(
                f"--probe-path must be an abfs:// or abfss:// URI, got: {explicit_probe_path!r}"
            )
        return explicit_probe_path.rstrip("/")

    if not storage_config.is_adls_backend():
        raise RuntimeError(
            "STORAGE_BACKEND must be set to 'adls' (or pass --probe-path abfss://...) "
            "to run the ADLS Gen2 smoke test."
        )
    return storage_config.build_adls_uri(
        f"_healthcheck/spark_adls_probe_{uuid.uuid4().hex}"
    )


def build_probe_spark_session(probe_path: str) -> SparkSession:
    """Create a Delta-enabled SparkSession configured for ADLS Gen2."""
    builder = (
        SparkSession.builder.appName("Verify_ADLS_Gen2_Connection")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
    )
    builder = storage_config.apply_storage_configs(builder, paths=[probe_path])
    return builder.getOrCreate()


def _cleanup_probe_path(spark: SparkSession, probe_path: str) -> None:
    """Delete the temporary Delta probe directory via Hadoop FileSystem."""
    jvm = spark.sparkContext._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()
    hadoop_path = jvm.org.apache.hadoop.fs.Path(probe_path)
    fs = hadoop_path.getFileSystem(hadoop_conf)
    if fs.exists(hadoop_path):
        fs.delete(hadoop_path, True)


def run_probe(probe_path: str) -> None:
    """Write, read back, verify DECIMAL(18, 8) precision, and clean up a Delta table on ADLS."""
    spark = build_probe_spark_session(probe_path)
    try:
        spark.sparkContext.setLogLevel("WARN")
        print(f"[INFO] Writing Delta probe to {probe_path}...")
        probe_df = spark.createDataFrame(
            [(datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC), EXPECTED_PRICE)],
            schema=PROBE_SCHEMA,
        )
        probe_df.write.format("delta").mode("overwrite").save(probe_path)

        result_rows = spark.read.format("delta").load(probe_path).collect()
        if len(result_rows) != 1:
            raise AssertionError(
                f"Expected 1 probe row from {probe_path}, got {len(result_rows)}"
            )
        actual_price = result_rows[0]["close_price"]
        if actual_price != EXPECTED_PRICE:
            raise AssertionError(
                f"DECIMAL(18, 8) round-trip mismatch: expected {EXPECTED_PRICE}, got {actual_price}"
            )
        print(
            f"[OK] Spark successfully wrote, read, and verified Delta DECIMAL(18, 8) at {probe_path}."
        )
    finally:
        try:
            _cleanup_probe_path(spark, probe_path)
            print(f"[INFO] Cleaned up probe directory: {probe_path}")
        except Exception as cleanup_exc:  # noqa: BLE001
            print(
                f"[WARN] Failed to clean up probe directory {probe_path}: {cleanup_exc}",
                file=sys.stderr,
            )
        spark.stop()


def main(argv: list[str] | None = None) -> None:
    """Entrypoint for Spark ADLS Gen2 connectivity verification."""
    args = parse_args(argv)
    probe_path = resolve_probe_path(args.probe_path)
    run_probe(probe_path)


if __name__ == "__main__":
    main()
