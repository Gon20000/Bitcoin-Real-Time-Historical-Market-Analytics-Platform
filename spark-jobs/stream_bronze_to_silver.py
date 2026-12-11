import importlib
import logging
import os
import sys
import time
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

_SPARK_JOBS_DIR = str(Path(__file__).resolve().parent)
if _SPARK_JOBS_DIR not in sys.path:
    sys.path.insert(0, _SPARK_JOBS_DIR)

storage_config = importlib.import_module("storage_config")

logger = logging.getLogger(__name__)

KLINE_FIELDS = {
    "t": "open_time",
    "o": "open_price",
    "h": "high_price",
    "l": "low_price",
    "c": "close_price",
    "v": "base_asset_volume",
    "T": "close_time",
    "q": "quote_asset_volume",
    "n": "number_of_trades",
    "V": "taker_buy_base_volume",
    "Q": "taker_buy_quote_volume",
    "B": "ignore",
}

KLINE_SCHEMA = T.StructType(
    [
        T.StructField(
            source, T.LongType() if source in {"t", "T", "n"} else T.StringType()
        )
        for source in KLINE_FIELDS
    ]
    + [T.StructField("x", T.BooleanType())]
)

MESSAGE_SCHEMA = T.StructType([T.StructField("k", KLINE_SCHEMA)])

DEFAULT_OUTPUT_DIR = storage_config.resolve_silver_output_path()

# The previous Delta append sink used a different checkpoint.
CHECKPOINT_DIR = storage_config.resolve_checkpoint_dir()

MERGE_MAX_RETRIES = 5
COMPACT_EVERY_N_BATCHES = int(os.getenv("COMPACT_EVERY_N_BATCHES", "20"))


def get_spark_session(
    output_dir: str | None = None, checkpoint_dir: str | None = None
) -> SparkSession:
    resolved_output = output_dir or storage_config.resolve_silver_output_path()
    resolved_checkpoint = checkpoint_dir or storage_config.resolve_checkpoint_dir()
    builder = (
        SparkSession.builder.appName("Binance_Streaming_Silver_Ingest")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.caseSensitive", "true")
        .config(
            "spark.sql.shuffle.partitions",
            os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"),
        )
        # .config("spark.databricks.delta.optimizeWrite.enabled", "true")
        # .config("spark.databricks.delta.autoCompact.enabled", "true")
    )
    builder = storage_config.apply_storage_configs(
        builder, paths=[resolved_output, resolved_checkpoint]
    )
    return builder.getOrCreate()


def _to_epoch_seconds(col_name: str) -> Column:
    col = F.col(col_name)
    return (
        F.when(col >= 100_000_000_000_000, F.expr(f"{col_name} DIV 1000000"))
        .when(col >= 100_000_000_000, F.expr(f"{col_name} DIV 1000"))
        .otherwise(col)
    )


def normalize_to_silver(raw_df: DataFrame) -> DataFrame:
    decimal_type = T.DecimalType(18, 8)

    cleaned_df = (
        raw_df.withColumn("open_time_sec", _to_epoch_seconds("open_time"))
        .withColumn("close_time_sec", _to_epoch_seconds("close_time"))
        .withColumn("open_time", F.timestamp_seconds("open_time_sec"))
        .withColumn("close_time", F.timestamp_seconds(F.col("close_time_sec") + 1))
    )

    silver_df = (
        cleaned_df.withColumn("open_price", F.col("open_price").cast(decimal_type))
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
    )

    silver_df = silver_df.withColumn("year", F.year("open_time")).withColumn(
        "month", F.month("open_time")
    )

    validation_filter = (
        F.col("open_time").isNotNull()
        & F.col("close_time").isNotNull()
        & (F.col("close_time") >= F.col("open_time"))
        & F.col("open_price").isNotNull()
        & (F.col("open_price") > 0)
        & F.col("high_price").isNotNull()
        & (F.col("high_price") > 0)
        & F.col("low_price").isNotNull()
        & (F.col("low_price") > 0)
        & F.col("close_price").isNotNull()
        & (F.col("close_price") > 0)
        & (F.col("high_price") >= F.greatest(F.col("open_price"), F.col("close_price")))
        & (F.col("low_price") <= F.least(F.col("open_price"), F.col("close_price")))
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

    final_columns = [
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
        "ignore",
        "year",
        "month",
    ]

    return silver_df.filter(validation_filter).select(final_columns)


def transform_kafka_to_silver(kafka_df: DataFrame) -> DataFrame:
    klines = kafka_df.select(
        F.from_json(F.col("value").cast("string"), MESSAGE_SCHEMA)
        .getField("k")
        .alias("k")
    ).filter(F.col("k.x"))

    raw_df = klines.select(
        *[
            F.col("k").getField(source).alias(target)
            for source, target in KLINE_FIELDS.items()
        ]
    )
    return normalize_to_silver(raw_df)


def merge_into_silver(batch_df: DataFrame, batch_id: int) -> None:
    candles = batch_df.dropDuplicates(["open_time"]).persist()
    try:
        partitions = candles.select("year", "month").distinct().collect()
        if not partitions:
            return

        spark = candles.sparkSession
        partition_predicates = " OR ".join(
            f"(target.year = {int(row.year)} AND target.month = {int(row.month)})"
            for row in partitions
        )
        merge_condition = (
            f"({partition_predicates}) AND target.open_time = source.open_time"
        )
        compact_filter = " OR ".join(
            f"(year = {int(row.year)} AND month = {int(row.month)})"
            for row in partitions
        )

        for attempt in range(1, MERGE_MAX_RETRIES + 1):
            try:
                if not DeltaTable.isDeltaTable(spark, DEFAULT_OUTPUT_DIR):
                    (
                        candles.limit(0)
                        .write.format("delta")
                        .mode("ignore")
                        .partitionBy("year", "month")
                        .save(DEFAULT_OUTPUT_DIR)
                    )
                target_table = DeltaTable.forPath(spark, DEFAULT_OUTPUT_DIR)
                (
                    target_table.alias("target")
                    .merge(candles.alias("source"), merge_condition)
                    .whenNotMatchedInsertAll()
                    .execute()
                )
                row_count = candles.count()
                logger.info(
                    "Merged %s candle(s) in micro-batch %s across %s partition(s).",
                    row_count,
                    batch_id,
                    len(partitions),
                )
                trigger_mode = (
                    os.getenv("STREAM_TRIGGER_MODE", "continuous").strip().lower()
                )
                if COMPACT_EVERY_N_BATCHES > 0 and (
                    trigger_mode == "available_now"
                    or (batch_id + 1) % COMPACT_EVERY_N_BATCHES == 0
                ):
                    target_table.optimize().where(compact_filter).executeCompaction()
                    logger.info(
                        "Compacted Silver Delta partitions (%s) at batch %s.",
                        compact_filter,
                        batch_id,
                    )
                return
            except Exception as exc:
                err_text = f"{type(exc).__name__}: {exc}"
                if (
                    "Concurrent" in err_text or "ProtocolChanged" in err_text
                ) and attempt < MERGE_MAX_RETRIES:
                    logger.warning(
                        "Delta write conflict on batch %s (attempt %s/%s); retrying...",
                        batch_id,
                        attempt,
                        MERGE_MAX_RETRIES,
                    )
                    time.sleep(min(2 ** (attempt - 1), 8))
                    continue
                raise
    finally:
        candles.unpersist()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )
    global DEFAULT_OUTPUT_DIR, CHECKPOINT_DIR
    DEFAULT_OUTPUT_DIR = storage_config.resolve_silver_output_path()
    CHECKPOINT_DIR = storage_config.resolve_checkpoint_dir()

    spark = get_spark_session(DEFAULT_OUTPUT_DIR, CHECKPOINT_DIR)
    try:
        spark.sparkContext.setLogLevel("WARN")

        kafka_df = (
            spark.readStream.format("kafka")
            .option(
                "kafka.bootstrap.servers",
                os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"),
            )
            .option(
                "subscribe", os.getenv("KAFKA_TOPIC", "prod.binance.btc_usdt_1s.v1")
            )
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false")
            .option(
                "maxOffsetsPerTrigger",
                os.getenv("KAFKA_MAX_OFFSETS_PER_TRIGGER", "50000"),
            )
            .load()
        )
        trigger_mode = os.getenv("STREAM_TRIGGER_MODE", "continuous").strip().lower()
        writer = (
            transform_kafka_to_silver(kafka_df)
            .writeStream.outputMode("append")
            .foreachBatch(merge_into_silver)
            .option("checkpointLocation", CHECKPOINT_DIR)
        )
        if trigger_mode == "available_now":
            writer = writer.trigger(availableNow=True)
        else:
            writer = writer.trigger(
                processingTime=os.getenv("STREAM_TRIGGER_INTERVAL", "5 seconds")
            )
        query = writer.start()
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
