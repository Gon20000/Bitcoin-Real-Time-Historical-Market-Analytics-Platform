"""PySpark batch ingestion and cleaning for Binance BTCUSDT klines."""

from __future__ import annotations

import argparse
import os
import sys
import time

from delta.tables import DeltaTable  # pyright: ignore[reportMissingImports]
from pyspark import StorageLevel  # pyright: ignore[reportMissingImports]
from pyspark.sql import DataFrame, SparkSession  # pyright: ignore[reportMissingImports]
from pyspark.sql import functions as F  # pyright: ignore[reportMissingImports]
from pyspark.sql import types as T  # pyright: ignore[reportMissingImports]


DEFAULT_OUTPUT_DIR = os.getenv(
    "OUTPUT_DIR",
    "/opt/spark/data/silver/stg_binance_klines_1s",
)
SHUFFLE_PARTITIONS = max(1, int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "4")))
MERGE_MAX_RETRIES = max(1, int(os.getenv("DELTA_MERGE_MAX_RETRIES", "3")))
MERGE_RETRY_DELAY_SEC = max(
    1.0,
    float(os.getenv("DELTA_MERGE_RETRY_DELAY_SEC", "3")),
)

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

SILVER_COLUMNS = [
    "open_time",
    "open_price",
    "high_price",
    "low_price",
    "close_price",
    "base_asset_volume",
    "close_time",
    "quote_asset_volume",
    "number_of_trades",
    "taker_buy_base_asset_volume",
    "taker_buy_quote_asset_volume",
    "is_candle_closed",
    "year",
    "month",
]


def get_spark_session() -> SparkSession:
    """Create a UTC Delta-enabled Spark session."""
    return (
        SparkSession.builder.appName("Binance_Historical_Batch_Ingest")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.databricks.delta.optimizeWrite.enabled", "true")
        .getOrCreate()
    )


def parse_args() -> argparse.Namespace:
    """Parse explicit input paths and the one-time table initialization option."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--output-path", default=DEFAULT_OUTPUT_DIR)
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
        "--initial-load",
        action="store_true",
        help="Bulk append into an already initialized, empty Delta table.",
    )
    return parser.parse_args()


def initialize_empty_silver_table(spark: SparkSession, output_path: str) -> None:
    """Create the empty partitioned table once, before starting any writers."""
    if DeltaTable.isDeltaTable(spark, output_path):
        validate_silver_schema(spark, output_path)
        print(f"[INFO] Silver Delta table already exists: {output_path}")
        return

    schema = T.StructType(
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
    (
        spark.createDataFrame([], schema)
        .write.format("delta")
        .mode("errorifexists")
        .partitionBy("year", "month")
        .save(output_path)
    )
    print(f"[INFO] Initialized empty Silver Delta table: {output_path}")


def validate_silver_schema(spark: SparkSession, output_path: str) -> None:
    """Reject existing Silver tables that do not match the current column contract."""
    actual_columns = set(DeltaTable.forPath(spark, output_path).toDF().columns)
    expected_columns = set(SILVER_COLUMNS)
    if actual_columns != expected_columns:
        missing_columns = sorted(expected_columns - actual_columns)
        unexpected_columns = sorted(actual_columns - expected_columns)
        raise RuntimeError(
            f"Silver Delta table at {output_path} has an incompatible schema "
            f"(missing columns: {missing_columns}; unexpected columns: {unexpected_columns}). "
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
        .withColumn("quote_asset_volume", F.col("quote_asset_volume").cast(decimal_type))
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

    # Monthly archives are preferred over overlapping daily archives by the extractor.
    # Dedup remains a final guard for repeated timestamps in explicitly supplied files.
    return (
        silver_df.filter(valid)
        .dropDuplicates(["open_time"])
.repartition("year", "month")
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


def write_to_silver_delta(df: DataFrame, output_path: str) -> None:
    """Merge only source partitions and retry transient Delta transaction conflicts."""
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
        partitions = [
            (int(row["year"]), int(row["month"]))
            for row in cached_df.select("year", "month").distinct().collect()
            if row["year"] is not None and row["month"] is not None
        ]
        if not partitions:
            print("[INFO] No valid Silver rows; nothing to merge.")
            return

        partition_predicates = " OR ".join(
            f"(target.year = {year} AND target.month = {month})"
            for year, month in partitions
        )
        merge_condition = (
            f"({partition_predicates}) "
            "AND target.open_time = source.open_time "
            "AND target.year = source.year "
            "AND target.month = source.month"
        )
        changed_condition = " OR ".join(
            f"NOT (target.{column} <=> source.{column})"
            for column in SILVER_COLUMNS
        )

        for attempt in range(1, MERGE_MAX_RETRIES + 1):
            try:
                target_table = DeltaTable.forPath(spark, output_path)
                (
                    target_table.alias("target")
                    .merge(cached_df.alias("source"), merge_condition)
                    .whenMatchedUpdateAll(condition=changed_condition)
                    .whenNotMatchedInsertAll()
                    .execute()
                )
                print(
                    f"[INFO] Silver MERGE completed for {len(partitions)} "
                    "source partition(s)."
                )
                return
            except Exception as exc:
                if (
                    attempt < MERGE_MAX_RETRIES
                    and _is_concurrent_delta_conflict(exc)
                ):
                    delay = MERGE_RETRY_DELAY_SEC * (2 ** (attempt - 1))
                    print(
                        f"[WARN] Delta conflict on attempt "
                        f"{attempt}/{MERGE_MAX_RETRIES}; retrying in {delay:.1f}s."
                    )
                    time.sleep(delay)
                    continue
                raise
    finally:
        cached_df.unpersist()


def main() -> None:
    """Run explicit CSV ingestion in bulk-initialization or bounded MERGE mode."""
    args = parse_args()
    if args.initialize_empty_table and (args.input_files or args.initial_load):
        raise ValueError(
            "--initialize-empty-table cannot be combined with input files or --initial-load."
        )
    if not args.initialize_empty_table and not args.input_files:
        raise ValueError(
            "--input-files is required. The job will not scan the Bronze directory implicitly."
        )
    if args.initial_load and not args.input_files:
        raise ValueError("--initial-load requires --input-files.")

    invalid_files = [
        path for path in (args.input_files or []) if not path.lower().endswith(".csv")
    ]
    if invalid_files:
        raise ValueError(f"Only CSV inputs are supported. Invalid paths: {invalid_files}")

    spark = None
    try:
        spark = get_spark_session()
        spark.sparkContext.setLogLevel("WARN")

        if args.initialize_empty_table:
            initialize_empty_silver_table(spark, args.output_path)
            return

        print(f"[INFO] Reading {len(args.input_files)} explicitly selected CSV file(s).")
        print(f"[INFO] Silver Delta path: {args.output_path}")
        raw_df = (
            spark.read.format("csv")
            .schema(RAW_CSV_SCHEMA)
            .load(args.input_files)
        )
        silver_df = transform_to_silver(raw_df)

        if args.initial_load:
            write_initial_silver_load(silver_df, args.output_path)
        else:
            write_to_silver_delta(silver_df, args.output_path)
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
