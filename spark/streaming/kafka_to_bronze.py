"""Streaming path: Kafka -> Bronze Delta -> quality/quarantine -> reconciled Silver."""

from __future__ import annotations

import os

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from spark.transformations.canonical import SILVER_COLUMNS, canonicalize

FIELDS = [
    "observation_date",
    "city",
    "product",
    "product_category",
    "currency",
    "measurement_unit",
    "average_price",
    "min_price",
    "max_price",
    "source_system",
    "source_record_key",
    "provenance",
    "data_classification",
]
SCHEMA = StructType([StructField(name, StringType(), True) for name in FIELDS])


def process_microbatch(batch, batch_id: int, lakehouse: str) -> None:
    if batch.isEmpty():
        return
    bronze = batch.withColumn("stream_batch_id", F.lit(batch_id))
    bronze.write.format("delta").mode("append").save(f"{lakehouse}/bronze/stream_prices")

    candidates = canonicalize(bronze, "stream")
    invalid = candidates.filter("NOT quality_passed").select(*SILVER_COLUMNS)
    valid = (
        candidates.filter("quality_passed")
        .dropDuplicates(["observation_id"])
        .select(*SILVER_COLUMNS)
    )
    invalid.write.format("delta").mode("append").save(f"{lakehouse}/silver/invalid_prices")

    target = f"{lakehouse}/silver/observations"
    spark = batch.sparkSession
    if DeltaTable.isDeltaTable(spark, target):
        (
            DeltaTable.forPath(spark, target)
            .alias("target")
            .merge(valid.alias("source"), "target.observation_id = source.observation_id")
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        valid.write.format("delta").mode("overwrite").save(target)


def main() -> None:
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    lakehouse = os.getenv("LAKEHOUSE_URI", "s3a://soukpulse/lakehouse")
    checkpoint = os.getenv("CHECKPOINT_URI", "s3a://soukpulse/checkpoints")
    spark = SparkSession.builder.appName("soukpulse-kafka-to-silver").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", os.getenv("KAFKA_TOPIC_RAW", "morocco.prices.raw"))
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .load()
    )
    parsed = (
        kafka.select(
            F.col("value").cast("string").alias("raw_record"),
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("ingested_at"),
        )
        .withColumn("parsed", F.from_json("raw_record", SCHEMA))
        .select("*", "parsed.*")
        .drop("parsed")
        .withColumn("source_file", F.lit(None).cast("string"))
    )
    writer = parsed.writeStream.foreachBatch(
        lambda batch, batch_id: process_microbatch(batch, batch_id, lakehouse)
    ).option("checkpointLocation", f"{checkpoint}/kafka_to_silver")
    if os.getenv("SOUKPULSE_STREAM_ONCE", "false").lower() == "true":
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime="10 seconds")
    query = writer.start()
    query.awaitTermination()
    spark.stop()


if __name__ == "__main__":
    main()
