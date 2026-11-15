"""Assert real HCP Lambda-path and Gold Delta invariants."""

from __future__ import annotations

import argparse
import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--lakehouse", default="s3a://soukpulse/lakehouse")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("soukpulse-hcp-assertions").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    paths = {
        "bronze_batch": f"{args.lakehouse}/bronze/hcp_batch",
        "bronze_stream": f"{args.lakehouse}/bronze/hcp_stream",
        "silver": f"{args.lakehouse}/silver/hcp_observations",
        "invalid": f"{args.lakehouse}/silver/hcp_invalid",
        "gold_trends": f"{args.lakehouse}/gold/hcp_cpi_trends",
        "gold_cube": f"{args.lakehouse}/gold/hcp_cpi_cube",
    }
    frames = {name: spark.read.format("delta").load(path) for name, path in paths.items()}
    counts = {name: frame.count() for name, frame in frames.items()}
    duplicate_ids = (
        frames["silver"].groupBy("observation_id").count().filter(F.col("count") > 1).count()
    )
    assertions = {
        "silver": 318_304,
        "invalid": 0,
        "gold_trends": 318_304,
    }
    for name, expected in assertions.items():
        if counts[name] != expected:
            raise AssertionError(f"{name}: expected {expected}, got {counts[name]}")
    source_count = 318_304
    for name in ("bronze_batch", "bronze_stream"):
        if counts[name] < source_count or counts[name] % source_count:
            raise AssertionError(
                f"{name}: expected one or more complete immutable ingestions of "
                f"{source_count}, got {counts[name]}"
            )
    if counts["gold_cube"] <= 0:
        raise AssertionError("analytical cube is empty")
    if duplicate_ids:
        raise AssertionError(f"Silver contains {duplicate_ids} duplicated observation IDs")
    print(json.dumps({**counts, "duplicate_silver_ids": duplicate_ids}, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
