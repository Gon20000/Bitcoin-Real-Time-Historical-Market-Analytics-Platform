"""PySpark batch ingestion and cleaning for Binance BTCUSDT klines."""

from __future__ import annotations

import argparse
import importlib
import os
import re
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import TypeVar

from delta.tables import DeltaTable  # pyright: ignore[reportMissingImports]
from pyspark import StorageLevel  # pyright: ignore[reportMissingImports]
from pyspark.sql import DataFrame, SparkSession  # pyright: ignore[reportMissingImports]
from pyspark.sql import functions as F  # pyright: ignore[reportMissingImports]
from pyspark.sql import types as T  # pyright: ignore[reportMissingImports]

_SPARK_JOBS_DIR = str(Path(__file__).resolve().parent)
if _SPARK_JOBS_DIR not in sys.path:
    sys.path.insert(0, _SPARK_JOBS_DIR)

storage_config = importlib.import_module("storage_config")

_T = TypeVar("_T")

DEFAULT_OUTPUT_DIR = storage_config.resolve_silver_output_path()
SPARK_SHUFFLE_PARTITIONS_ENV = os.getenv("SPARK_SHUFFLE_PARTITIONS")
DELTA_TARGET_FILE_SIZE_BYTES = max(
    1024 * 1024,
    int(os.getenv("DELTA_TARGET_FILE_SIZE_BYTES", str(128 * 1024 * 1024))),
)
DEFAULT_VACUUM_RETENTION_HOURS = max(
    0,
    int(os.getenv("DELTA_VACUUM_RETENTION_HOURS", "168")),
)
MERGE_MAX_RETRIES = max(1, int(os.getenv("DELTA_MERGE_MAX_RETRIES", "3")))
MERGE_RETRY_DELAY_SEC = max(
    1.0,
    float(os.getenv("DELTA_MERGE_RETRY_DELAY_SEC", "3")),
)
PARTITION_PATTERN = re.compile(r"^(\d{4})-(0[1-9]|1[0-2])$")
MERGE_KEY_COLUMNS = {"open_time", "year", "month"}

RAW_CSV_SCHEMA = T.StructType(
    [
        T.StructField("open_time", T.LongType(), nullable=True),
        T.StructField("open_price", T.StringType(), nullable=True),
        T.StructField("high_price", T.StringType(), nullable=True),
        T.StructField("low_price", T.StringType(), nullable=True),
        T.StructField("close_price", T.StringType(), nullable=True),
        T.StructField("base_asset_volume", T.StringType(), nullable=True),
        T.StructField("close_time", T.LongType(), nullable=True),
        T.StructField("quote_asset_volume", T.StringType(), nullable=True),
        T.StructField("number_of_trades", T.LongType(), nullable=True),
        T.StructField("taker_buy_base_volume", T.StringType(), nullable=True),
        T.StructField("taker_buy_quote_volume", T.StringType(), nullable=True),
        T.StructField("ignore", T.StringType(), nullable=True),
    ]
)

SILVER_SCHEMA = T.StructType(
    [
        T.StructField("open_time", T.TimestampType(), nullable=True),
        T.StructField("open_price", T.DecimalType(18, 8), nullable=True),
        T.StructField("high_price", T.DecimalType(18, 8), nullable=True),
        T.StructField("low_price", T.DecimalType(18, 8), nullable=True),
        T.StructField("close_price", T.DecimalType(18, 8), nullable=True),
        T.StructField("base_asset_volume", T.DecimalType(18, 8), nullable=True),
        T.StructField("close_time", T.TimestampType(), nullable=True),
        T.StructField("quote_asset_volume", T.DecimalType(18, 8), nullable=True),
        T.StructField("number_of_trades", T.LongType(), nullable=True),
        T.StructField(
            "taker_buy_base_asset_volume",
            T.DecimalType(18, 8),
            nullable=True,
        ),
        T.StructField(
            "taker_buy_quote_asset_volume",
            T.DecimalType(18, 8),
            nullable=True,
        ),
        T.StructField("is_candle_closed", T.BooleanType(), nullable=True),
        T.StructField("year", T.IntegerType(), nullable=True),
        T.StructField("month", T.IntegerType(), nullable=True),
    ]
)
SILVER_COLUMNS = [field.name for field in SILVER_SCHEMA.fields]
SILVER_VALUE_COLUMNS = [
    column for column in SILVER_COLUMNS if column not in MERGE_KEY_COLUMNS
]


def resolve_shuffle_partitions(
    default_parallelism: int,
    *,
    initial_load: bool,
    configured: str | None = None,
) -> int:
    """Choose shuffle partitions scaled for 315M-row initial loads or bounded daily MERGE."""
    if configured is not None and configured.strip():
        return max(1, int(configured))
    parallelism = max(1, int(default_parallelism))
    if initial_load:
        return max(128, parallelism * 4)
    return max(4, min(32, parallelism * 2))


def get_spark_session(
    *, initial_load: bool = False, storage_paths: list[str] | None = None
) -> SparkSession:
    """Create a UTC Delta-enabled Spark session tuned for cloud or local workloads."""
    builder = (
        SparkSession.builder.appName("Binance_Historical_Batch_Ingest")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "134217728")
        .config("spark.databricks.delta.optimizeWrite.enabled", "true")
        .config(
            "spark.databricks.delta.targetFileSize",
            str(DELTA_TARGET_FILE_SIZE_BYTES),
        )
    )
    builder = storage_config.apply_storage_configs(builder, paths=storage_paths)
    spark = builder.getOrCreate()
    shuffle_partitions = resolve_shuffle_partitions(
        spark.sparkContext.defaultParallelism,
        initial_load=initial_load,
        configured=SPARK_SHUFFLE_PARTITIONS_ENV,
    )
    spark.conf.set("spark.sql.shuffle.partitions", str(shuffle_partitions))
    return spark


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse explicit input paths, initialization, and Delta maintenance options."""
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--output-path", default=storage_config.resolve_silver_output_path()
    )
    parser.add_argument(
        "--input-files",
        nargs="+",
        help="Explicit CSV files to ingest. The bronze directory is never scanned implicitly.",
    )
    parser.add_argument(
        "--initialize-empty-table",
        action="store_true",
        help="Create the empty partitioned Delta table, then exit. Run before starting writers.",
    )
    parser.add_argument(
        "--ensure-table",
        action="store_true",
        help="Idempotently initialize or validate the Silver Delta table before ingesting in this session.",
    )
    parser.add_argument(
        "--initial-load",
        action="store_true",
        help="Bulk append into an already initialized, empty Delta table.",
    )
    parser.add_argument(
        "--maintain-table",
        action="store_true",
        help="Run Delta OPTIMIZE compaction (and optional VACUUM), then exit.",
    )
    parser.add_argument(
        "--optimize-after-write",
        action="store_true",
        help="Run partition-scoped Delta OPTIMIZE on touched partitions after MERGE in this session.",
    )
    parser.add_argument(
        "--run-vacuum",
        action="store_true",
        help="Also run Delta VACUUM alongside --optimize-after-write or --maintain-table.",
    )
    parser.add_argument(
        "--partitions",
        nargs="*",
        help="Optional YYYY-MM partitions to scope Delta OPTIMIZE during --maintain-table.",
    )
    parser.add_argument(
        "--vacuum-retention-hours",
        type=int,
        default=DEFAULT_VACUUM_RETENTION_HOURS,
        help="Retention period in hours for Delta VACUUM (default: 168).",
    )
    return parser.parse_args(argv)


def _parse_partition_specs(partitions: list[str]) -> list[tuple[int, int]]:
    """Validate and sort YYYY-MM partition strings into (year, month) tuples."""
    parsed: set[tuple[int, int]] = set()
    for spec in partitions:
        match = PARTITION_PATTERN.match(spec.strip())
        if not match:
            raise ValueError(
                f"Invalid partition '{spec}'. Expected YYYY-MM format (e.g. 2026-11)."
            )
        parsed.add((int(match.group(1)), int(match.group(2))))
    return sorted(parsed)


def validate_cli_args(args: argparse.Namespace) -> None:
    """Validate mutually exclusive CLI modes and arguments."""
    if args.vacuum_retention_hours < 0:
        raise ValueError("--vacuum-retention-hours must be non-negative.")

    if args.initialize_empty_table and (
        args.input_files
        or args.initial_load
        or args.maintain_table
        or args.partitions
        or args.ensure_table
        or args.optimize_after_write
        or args.run_vacuum
    ):
        raise ValueError(
            "--initialize-empty-table cannot be combined with ingestion or maintenance flags."
        )
    if args.maintain_table and (
        args.input_files
        or args.initial_load
        or args.ensure_table
        or args.optimize_after_write
    ):
        raise ValueError(
            "--maintain-table cannot be combined with ingestion, --ensure-table, or --optimize-after-write."
        )
    if args.run_vacuum and not (args.maintain_table or args.optimize_after_write):
        raise ValueError(
            "--run-vacuum requires --maintain-table or --optimize-after-write."
        )
    if args.initial_load and args.optimize_after_write:
        raise ValueError(
            "--optimize-after-write cannot be combined with --initial-load."
        )
    if args.partitions and not args.maintain_table:
        raise ValueError("--partitions can only be used with --maintain-table.")
    if args.partitions:
        _parse_partition_specs(args.partitions)

    if (
        not args.initialize_empty_table
        and not args.maintain_table
        and not args.input_files
    ):
        raise ValueError(
            "--input-files is required. The job will not scan the Bronze directory implicitly."
        )
    if args.initial_load and not args.input_files:
        raise ValueError("--initial-load requires --input-files.")

    invalid_files = [
        path for path in (args.input_files or []) if not path.lower().endswith(".csv")
    ]
    if invalid_files:
        raise ValueError(
            f"Only CSV inputs are supported. Invalid paths: {invalid_files}"
        )


def initialize_empty_silver_table(spark: SparkSession, output_path: str) -> None:
    """Create the empty partitioned table once, before starting any writers."""
    if DeltaTable.isDeltaTable(spark, output_path):
        validate_silver_schema(spark, output_path)
        print(f"[INFO] Silver Delta table already exists: {output_path}")
        return

    try:
        (
            spark.createDataFrame([], SILVER_SCHEMA)
            .write.format("delta")
            .mode("errorifexists")
            .partitionBy("year", "month")
            .save(output_path)
        )
        print(f"[INFO] Initialized empty Silver Delta table: {output_path}")
    except Exception:
        if DeltaTable.isDeltaTable(spark, output_path):
            validate_silver_schema(spark, output_path)
            print(f"[INFO] Silver Delta table initialized concurrently: {output_path}")
            return
        raise


def validate_silver_schema(spark: SparkSession, output_path: str) -> None:
    """Reject existing Silver tables that do not match the current column/type contract."""
    actual_fields = {
        field.name: field.dataType
        for field in DeltaTable.forPath(spark, output_path).toDF().schema.fields
    }
    expected_fields = {field.name: field.dataType for field in SILVER_SCHEMA.fields}

    actual_columns = set(actual_fields)
    expected_columns = set(expected_fields)
    mismatched_types = [
        f"{name} (expected {expected_fields[name].simpleString()}, got {actual_fields[name].simpleString()})"
        for name in sorted(actual_columns & expected_columns)
        if actual_fields[name] != expected_fields[name]
    ]

    if actual_columns != expected_columns or mismatched_types:
        missing_columns = sorted(expected_columns - actual_columns)
        unexpected_columns = sorted(actual_columns - expected_columns)
        raise RuntimeError(
            f"Silver Delta table at {output_path} has an incompatible schema "
            f"(missing columns: {missing_columns}; unexpected columns: {unexpected_columns}; "
            f"type mismatches: {mismatched_types}). "
            "Stop ingestion writers and migrate or rebuild the table to match the current "
            "Silver schema before retrying."
        )


def transform_to_silver(raw_df: DataFrame) -> DataFrame:
    """Normalize timestamps and types, validate rows, and derive partitions."""
    decimal_type = T.DecimalType(18, 8)

    open_time_sec = (
        F.when(
            F.col("open_time") >= 100_000_000_000_000,
            F.expr("open_time DIV 1000000"),
        )
        .when(
            F.col("open_time") >= 100_000_000_000,
            F.expr("open_time DIV 1000"),
        )
        .otherwise(F.col("open_time"))
    )
    close_time_sec = (
        F.when(
            F.col("close_time") >= 100_000_000_000_000,
            F.expr("close_time DIV 1000000"),
        )
        .when(
            F.col("close_time") >= 100_000_000_000,
            F.expr("close_time DIV 1000"),
        )
        .otherwise(F.col("close_time"))
    )

    silver_df = (
        raw_df.withColumn("open_time_sec", open_time_sec.cast(T.LongType()))
        .withColumn("close_time_sec", close_time_sec.cast(T.LongType()))
        .withColumn("open_time", F.timestamp_seconds("open_time_sec"))
        # Binance close timestamps are inclusive; Silver uses the next-second boundary.
        .withColumn(
            "close_time",
            F.timestamp_seconds(F.col("close_time_sec") + 1),
        )
        .withColumn("open_price", F.col("open_price").cast(decimal_type))
        .withColumn("high_price", F.col("high_price").cast(decimal_type))
        .withColumn("low_price", F.col("low_price").cast(decimal_type))
        .withColumn("close_price", F.col("close_price").cast(decimal_type))
        .withColumn("base_asset_volume", F.col("base_asset_volume").cast(decimal_type))
        .withColumn(
            "quote_asset_volume", F.col("quote_asset_volume").cast(decimal_type)
        )
        .withColumn(
            "taker_buy_base_asset_volume",
            F.col("taker_buy_base_volume").cast(decimal_type),
        )
        .withColumn(
            "taker_buy_quote_asset_volume",
            F.col("taker_buy_quote_volume").cast(decimal_type),
        )
        .withColumn("is_candle_closed", F.lit(True))
        .withColumn("year", F.year("open_time"))
        .withColumn("month", F.month("open_time"))
    )

    valid = (
        F.col("open_time").isNotNull()
        & F.col("close_time").isNotNull()
        & (F.col("close_time") > F.col("open_time"))
        & F.col("open_price").isNotNull()
        & (F.col("open_price") > 0)
        & F.col("high_price").isNotNull()
        & (F.col("high_price") > 0)
        & F.col("low_price").isNotNull()
        & (F.col("low_price") > 0)
        & F.col("close_price").isNotNull()
        & (F.col("close_price") > 0)
        & (F.col("high_price") >= F.greatest("open_price", "close_price"))
        & (F.col("low_price") <= F.least("open_price", "close_price"))
        & (F.col("high_price") >= F.col("low_price"))
        & F.col("base_asset_volume").isNotNull()
        & (F.col("base_asset_volume") >= 0)
        & F.col("quote_asset_volume").isNotNull()
        & (F.col("quote_asset_volume") >= 0)
        & F.col("number_of_trades").isNotNull()
        & (F.col("number_of_trades") >= 0)
        & F.col("taker_buy_base_asset_volume").isNotNull()
        & (F.col("taker_buy_base_asset_volume") >= 0)
        & (F.col("taker_buy_base_asset_volume") <= F.col("base_asset_volume"))
        & F.col("taker_buy_quote_asset_volume").isNotNull()
        & (F.col("taker_buy_quote_asset_volume") >= 0)
        & (F.col("taker_buy_quote_asset_volume") <= F.col("quote_asset_volume"))
    )

    # Partition first so dedup + chronological sort happen in a single shuffle per (year, month).
    return (
        silver_df.filter(valid)
        .repartition("year", "month")
        .dropDuplicates(["year", "month", "open_time"])
        .sortWithinPartitions("open_time")
        .select(SILVER_COLUMNS)
    )


def _is_concurrent_delta_conflict(exc: Exception) -> bool:
    """Return whether an exception appears to be a transient Delta write conflict."""
    markers = (
        "ConcurrentAppendException",
        "ConcurrentWriteException",
        "ConcurrentDeleteReadException",
        "ConcurrentDeleteDeleteException",
        "ConcurrentTransactionException",
        "MetadataChangedException",
        "ProtocolChangedException",
        "DELTA_CONCURRENT",
    )
    return any(marker in f"{type(exc).__name__}: {exc}" for marker in markers)


def _execute_with_delta_retry(operation_name: str, fn: Callable[[], _T]) -> _T:
    """Execute a Delta table operation with exponential backoff on transient conflicts."""
    for attempt in range(1, MERGE_MAX_RETRIES + 1):
        try:
            return fn()
        except Exception as exc:
            if attempt < MERGE_MAX_RETRIES and _is_concurrent_delta_conflict(exc):
                delay = MERGE_RETRY_DELAY_SEC * (2 ** (attempt - 1))
                print(
                    f"[WARN] Delta conflict during {operation_name} on attempt "
                    f"{attempt}/{MERGE_MAX_RETRIES}; retrying in {delay:.1f}s."
                )
                time.sleep(delay)
                continue
            raise
    raise RuntimeError(f"Unreachable retry exit for {operation_name}")


def write_initial_silver_load(df: DataFrame, output_path: str) -> None:
    """Bulk append the one-time historical load to an initialized empty Delta table."""
    spark = df.sparkSession
    if not DeltaTable.isDeltaTable(spark, output_path):
        raise RuntimeError(
            f"Silver Delta table does not exist at {output_path}. "
            "Initialize it before running --initial-load."
        )
    validate_silver_schema(spark, output_path)

    target = DeltaTable.forPath(spark, output_path)
    if target.toDF().limit(1).count() != 0:
        raise RuntimeError(
            "--initial-load requires an empty Silver table. "
            "Use the normal MERGE mode for subsequent ingestion."
        )

    # Initial bulk loads avoid MERGE's target matching and rewrite overhead.
    df.write.format("delta").mode("append").save(output_path)
    print("[INFO] Initial historical data appended to Silver.")


def write_to_silver_delta(df: DataFrame, output_path: str) -> list[tuple[int, int]]:
    """Merge only source partitions, retry conflicts, and return touched partitions."""
    spark = df.sparkSession
    if not DeltaTable.isDeltaTable(spark, output_path):
        raise RuntimeError(
            f"Silver Delta table does not exist at {output_path}. "
            "Run once with --initialize-empty-table before starting writers."
        )
    validate_silver_schema(spark, output_path)

    # This path is intended for bounded daily/backfill batches, not the full history.
    cached_df = df.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        partition_bounds = sorted(
            (
                int(row["year"]),
                int(row["month"]),
                str(row["min_open_time"]),
                str(row["max_open_time"]),
            )
            for row in (
                cached_df.filter(
                    F.col("year").isNotNull()
                    & F.col("month").isNotNull()
                    & F.col("open_time").isNotNull()
                )
                .groupBy("year", "month")
                .agg(
                    F.date_format(
                        F.min("open_time"), "yyyy-MM-dd HH:mm:ss.SSSSSS"
                    ).alias("min_open_time"),
                    F.date_format(
                        F.max("open_time"), "yyyy-MM-dd HH:mm:ss.SSSSSS"
                    ).alias("max_open_time"),
                )
                .collect()
            )
        )
        if not partition_bounds:
            print("[INFO] No valid Silver rows; nothing to merge.")
            return []

        partitions = [(year, month) for year, month, _, _ in partition_bounds]
        partition_predicates = " OR ".join(
            f"(target.year = {year} AND target.month = {month} "
            f"AND target.open_time >= TIMESTAMP '{min_ts}' "
            f"AND target.open_time <= TIMESTAMP '{max_ts}')"
            for year, month, min_ts, max_ts in partition_bounds
        )
        merge_condition = (
            f"({partition_predicates}) "
            "AND target.open_time = source.open_time "
            "AND target.year = source.year "
            "AND target.month = source.month"
        )
        changed_condition = " OR ".join(
            f"NOT (target.{column} <=> source.{column})"
            for column in SILVER_VALUE_COLUMNS
        )

        def _run_merge() -> None:
            target_table = DeltaTable.forPath(spark, output_path)
            (
                target_table.alias("target")
                .merge(cached_df.alias("source"), merge_condition)
                .whenMatchedUpdateAll(condition=changed_condition)
                .whenNotMatchedInsertAll()
                .execute()
            )

        _execute_with_delta_retry("Silver MERGE", _run_merge)
        print(
            f"[INFO] Silver MERGE completed for {len(partitions)} source partition(s)."
        )
        return partitions
    finally:
        cached_df.unpersist()


def maintain_silver_delta_table(
    spark: SparkSession,
    output_path: str,
    *,
    partitions: list[str] | None = None,
    run_vacuum: bool = True,
    vacuum_retention_hours: int = DEFAULT_VACUUM_RETENTION_HOURS,
) -> None:
    """Compact small Delta files via OPTIMIZE and optionally purge stale files via VACUUM."""
    if not DeltaTable.isDeltaTable(spark, output_path):
        raise RuntimeError(
            f"Silver Delta table does not exist at {output_path}. "
            "Initialize it before running --maintain-table."
        )
    validate_silver_schema(spark, output_path)

    partition_specs = _parse_partition_specs(partitions or [])
    partition_filter = (
        " OR ".join(
            f"(year = {year} AND month = {month})" for year, month in partition_specs
        )
        if partition_specs
        else None
    )

    def _run_optimize() -> None:
        target_table = DeltaTable.forPath(spark, output_path)
        optimize_builder = target_table.optimize()
        if partition_filter:
            optimize_builder = optimize_builder.where(partition_filter)
        optimize_builder.executeCompaction()

    _execute_with_delta_retry("Silver OPTIMIZE", _run_optimize)
    print(
        f"[INFO] Silver OPTIMIZE completed "
        f"(scope={partition_filter or 'ALL partitions'})."
    )

    if not run_vacuum:
        print("[INFO] Skipping Silver VACUUM (not scheduled for this run).")
        return

    def _run_vacuum() -> None:
        target_table = DeltaTable.forPath(spark, output_path)
        target_table.vacuum(retentionHours=vacuum_retention_hours)

    _execute_with_delta_retry("Silver VACUUM", _run_vacuum)
    print(f"[INFO] Silver VACUUM completed (retentionHours={vacuum_retention_hours}).")


def main() -> None:
    """Run explicit CSV ingestion in initialization, maintenance, bulk, or MERGE mode."""
    args = parse_args()
    validate_cli_args(args)

    spark = None
    try:
        spark = get_spark_session(
            initial_load=bool(args.initial_load),
            storage_paths=[args.output_path, *(args.input_files or [])],
        )
        spark.sparkContext.setLogLevel("WARN")

        if args.initialize_empty_table:
            initialize_empty_silver_table(spark, args.output_path)
            return

        if args.maintain_table:
            maintain_silver_delta_table(
                spark,
                args.output_path,
                partitions=args.partitions,
                run_vacuum=True,
                vacuum_retention_hours=args.vacuum_retention_hours,
            )
            return

        if args.ensure_table:
            initialize_empty_silver_table(spark, args.output_path)

        print(
            f"[INFO] Reading {len(args.input_files)} explicitly selected CSV file(s)."
        )
        print(f"[INFO] Silver Delta path: {args.output_path}")
        raw_df = spark.read.format("csv").schema(RAW_CSV_SCHEMA).load(args.input_files)
        silver_df = transform_to_silver(raw_df)

        if args.initial_load:
            write_initial_silver_load(silver_df, args.output_path)
        else:
            touched_partitions = write_to_silver_delta(silver_df, args.output_path)
            if args.optimize_after_write and touched_partitions:
                partition_specs = [
                    f"{year:04d}-{month:02d}" for year, month in touched_partitions
                ]
                maintain_silver_delta_table(
                    spark,
                    args.output_path,
                    partitions=partition_specs,
                    run_vacuum=bool(args.run_vacuum),
                    vacuum_retention_hours=args.vacuum_retention_hours,
                )
        print("[INFO] Silver ingestion completed successfully.")
    except Exception as exc:
        print(f"[ERROR] Silver ingestion failed: {exc}", file=sys.stderr)
        raise
    finally:
        if spark is not None:
            print("[INFO] Shutting down Spark session...")
            spark.stop()


if __name__ == "__main__":
    main()
