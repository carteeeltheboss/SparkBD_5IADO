"""Batch path: source CSV -> immutable Bronze -> validated/reconciled Silver Delta."""

from __future__ import annotations

import argparse

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.transformations.canonical import SILVER_COLUMNS, canonicalize


def upsert_silver(spark: SparkSession, valid, target: str) -> None:
    if DeltaTable.isDeltaTable(spark, target):
        (
            DeltaTable.forPath(spark, target)
            .alias("target")
            .merge(valid.alias("source"), "target.observation_id = source.observation_id")
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        valid.write.format("delta").mode("overwrite").partitionBy("observation_date").save(target)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--lakehouse", default="s3a://soukpulse/lakehouse")
    parser.add_argument("--source-system", default="unverified_file")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("soukpulse-batch-to-silver").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    raw = spark.read.option("header", True).option("inferSchema", False).csv(args.input)
    if "source_system" not in raw.columns:
        raw = raw.withColumn("source_system", F.lit(args.source_system))
    for optional in (
        "product_category",
        "min_price",
        "max_price",
        "source_record_key",
        "provenance",
        "data_classification",
    ):
        if optional not in raw.columns:
            raw = raw.withColumn(optional, F.lit(None).cast("string"))

    bronze = (
        raw.withColumn("raw_record", F.to_json(F.struct(*[F.col(name) for name in raw.columns])))
        .withColumn("ingestion_path", F.lit("batch"))
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("source_file", F.input_file_name())
        .withColumn("kafka_topic", F.lit(None).cast("string"))
        .withColumn("kafka_partition", F.lit(None).cast("integer"))
        .withColumn("kafka_offset", F.lit(None).cast("long"))
    )
    bronze.write.format("delta").mode("append").save(f"{args.lakehouse}/bronze/batch_prices")

    candidates = canonicalize(bronze, "batch")
    valid = (
        candidates.filter("quality_passed")
        .dropDuplicates(["observation_id"])
        .select(*SILVER_COLUMNS)
    )
    invalid = candidates.filter("NOT quality_passed").select(*SILVER_COLUMNS)
    invalid.write.format("delta").mode("append").save(f"{args.lakehouse}/silver/invalid_prices")
    upsert_silver(spark, valid, f"{args.lakehouse}/silver/observations")
    spark.stop()


if __name__ == "__main__":
    main()
