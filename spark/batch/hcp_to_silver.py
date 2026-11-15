"""HCP batch path: validated canonical CSV to Bronze and reconciled Silver Delta."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.transformations.hcp_canonical import canonicalize_hcp, merge_hcp_silver


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--quality-report", required=True)
    parser.add_argument("--lakehouse", default="s3a://soukpulse/lakehouse")
    args = parser.parse_args()
    report = json.loads(Path(args.quality_report).read_text(encoding="utf-8"))
    if not report.get("success"):
        raise RuntimeError("Great Expectations gate failed; refusing Silver promotion")

    spark = SparkSession.builder.appName("soukpulse-hcp-batch").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    raw = spark.read.option("header", True).option("inferSchema", False).csv(args.input)
    bronze = (
        raw.withColumn("raw_record", F.to_json(F.struct(*[F.col(name) for name in raw.columns])))
        .withColumn("ingestion_path", F.lit("batch"))
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("source_file", F.input_file_name())
        .withColumn("kafka_topic", F.lit(None).cast("string"))
        .withColumn("kafka_partition", F.lit(None).cast("integer"))
        .withColumn("kafka_offset", F.lit(None).cast("long"))
    )
    bronze.write.format("delta").mode("append").save(f"{args.lakehouse}/bronze/hcp_batch")
    candidates = canonicalize_hcp(bronze, "batch")
    candidates.filter("NOT quality_passed").write.format("delta").mode("append").save(
        f"{args.lakehouse}/silver/hcp_invalid"
    )
    merge_hcp_silver(
        spark,
        candidates.filter("quality_passed"),
        f"{args.lakehouse}/silver/hcp_observations",
    )
    spark.stop()


if __name__ == "__main__":
    main()
