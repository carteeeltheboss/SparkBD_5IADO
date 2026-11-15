"""Historical HCP replay: Kafka to Bronze and idempotent Silver Delta."""

from __future__ import annotations

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from spark.transformations.hcp_canonical import HCP_FIELDS, canonicalize_hcp, merge_hcp_silver

SCHEMA = StructType([StructField(name, StringType(), True) for name in HCP_FIELDS])


def process_microbatch(batch, batch_id: int, lakehouse: str) -> None:
    if batch.isEmpty():
        return
    bronze = batch.withColumn("stream_batch_id", F.lit(batch_id))
    bronze.write.format("delta").mode("append").save(f"{lakehouse}/bronze/hcp_stream")
    candidates = canonicalize_hcp(bronze, "stream")
    candidates.filter("NOT quality_passed").write.format("delta").mode("append").save(
        f"{lakehouse}/silver/hcp_invalid"
    )
    merge_hcp_silver(
        batch.sparkSession,
        candidates.filter("quality_passed"),
        f"{lakehouse}/silver/hcp_observations",
    )


def main() -> None:
    spark = SparkSession.builder.appName("soukpulse-hcp-stream").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    lakehouse = os.getenv("LAKEHOUSE_URI", "s3a://soukpulse/lakehouse")
    checkpoint = os.getenv("CHECKPOINT_URI", "s3a://soukpulse/checkpoints")
    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
        .option("subscribe", os.getenv("KAFKA_HCP_TOPIC_RAW", "morocco.hcp.cpi.raw"))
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
        lambda frame, batch_id: process_microbatch(frame, batch_id, lakehouse)
    ).option("checkpointLocation", f"{checkpoint}/hcp_kafka_to_silver")
    writer = (
        writer.trigger(availableNow=True)
        if os.getenv("SOUKPULSE_STREAM_ONCE", "false").lower() == "true"
        else writer.trigger(processingTime="10 seconds")
    )
    writer.start().awaitTermination()
    spark.stop()


if __name__ == "__main__":
    main()
