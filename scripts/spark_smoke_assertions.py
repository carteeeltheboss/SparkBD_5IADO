"""Assertions for the synthetic Docker/Spark integration smoke test."""

from __future__ import annotations

import os

from pyspark.sql import SparkSession


def count_delta(spark: SparkSession, path: str) -> int:
    return spark.read.format("delta").load(path).count()


def main() -> None:
    root = os.getenv("LAKEHOUSE_URI", "s3a://soukpulse/lakehouse")
    spark = SparkSession.builder.appName("soukpulse-smoke-assertions").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    expected = {
        "bronze/batch_prices": 74,
        "bronze/stream_prices": 74,
        "silver/observations": 72,
        "silver/invalid_prices": 4,
        "gold/monthly_prices": 72,
    }
    actual = {name: count_delta(spark, f"{root}/{name}") for name in expected}
    print(f"Synthetic Delta row counts: {actual}")
    if actual != expected:
        raise AssertionError(f"expected {expected}, received {actual}")
    spark.stop()


if __name__ == "__main__":
    main()
