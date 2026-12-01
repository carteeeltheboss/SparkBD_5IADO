"""Replay the HCP CSV through Kafka Connect and stream the messages to Bronze."""

import argparse
import json
import os
import shutil
import time
import urllib.error
import urllib.request
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from pipeline.ingest import CSV, FIELDS, REPLAY
from soukpulse.profiling import sha256_file


def publish_replay() -> None:
    ready = REPLAY / "ready"
    ready.mkdir(parents=True, exist_ok=True)
    connector = json.loads(Path("ingestion/connectors/hcp-filepulse.json").read_text())
    address = f"http://kafka-connect:8083/connectors/{connector['name']}/config"
    try:
        with urllib.request.urlopen(address, timeout=30) as response:
            current = json.load(response)
    except urllib.error.HTTPError as error:
        if error.code != 404:
            raise
        current = {}
    config = connector["config"]
    if any(current.get(key) != value for key, value in config.items()):
        request = urllib.request.Request(
            address, data=json.dumps(config).encode(),
            headers={"Content-Type": "application/json"}, method="PUT",
        )
        with urllib.request.urlopen(request, timeout=30):
            pass

    name = f"hcp_i4166_replay_{sha256_file(CSV)}.csv"
    incoming = ready / name
    finished = REPLAY / "finished" / name
    failed = finished.parent / "failed" / name
    if not finished.exists() and not failed.exists() and not incoming.exists():
        # FilePulse only sees the final filename after the copy is complete.
        staged = REPLAY / "replay.tmp"
        shutil.copyfile(CSV, staged)
        staged.replace(incoming)
    for _ in range(120):
        if failed.exists():
            raise RuntimeError(f"Kafka Connect rejected {failed}")
        if finished.exists():
            print(f"Kafka Connect finished {name}")
            return
        time.sleep(5)
    raise TimeoutError(f"Kafka Connect did not finish {name} within 10 minutes")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--continuous", action="store_true")
    args = parser.parse_args()
    if not args.continuous:
        publish_replay()

    lakehouse = os.environ["LAKEHOUSE_URI"]
    checkpoint = f"{os.environ['CHECKPOINT_URI']}/hcp_kafka_to_silver"
    spark = SparkSession.builder.appName("soukpulse-hcp-stream").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "morocco.hcp.cpi.raw")
        .option("startingOffsets", "earliest")
        .load()
    )
    schema = StructType([StructField(name, StringType()) for name in FIELDS])
    bronze = (
        kafka.select(
            F.col("value").cast("string").alias("raw_record"),
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("ingested_at"),
        )
        .withColumn("parsed", F.from_json("raw_record", schema))
        .select("*", "parsed.*")
        .drop("parsed")
        .withColumn("source_file", F.lit(None).cast("string"))
        .withColumn("replay_classification", F.lit("HISTORICAL_REPLAY_NOT_LIVE"))
    )

    def write_bronze(batch, batch_id):
        # The checkpoint and Delta transaction ID make a retried microbatch safe.
        (
            batch.withColumn("stream_batch_id", F.lit(batch_id))
            .write.format("delta").mode("append")
            .option("txnAppId", checkpoint)
            .option("txnVersion", batch_id)
            .save(f"{lakehouse}/bronze/hcp_stream")
        )

    writer = bronze.writeStream.foreachBatch(write_bronze).option("checkpointLocation", checkpoint)
    if args.continuous:
        writer = writer.trigger(processingTime="10 seconds")
    else:
        writer = writer.trigger(availableNow=True)
    writer.start().awaitTermination()
    spark.stop()


if __name__ == "__main__":
    main()
