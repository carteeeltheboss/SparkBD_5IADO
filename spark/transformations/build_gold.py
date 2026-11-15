"""Build reconciled monthly Gold aggregates and month-over-month variation."""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--lakehouse", default="s3a://soukpulse/lakehouse")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("soukpulse-build-gold").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    silver = spark.read.format("delta").load(f"{args.lakehouse}/silver/observations")

    monthly = silver.groupBy(
        F.trunc("observation_date", "month").alias("month"),
        "city",
        "product",
        "product_category",
        "currency",
        "measurement_unit",
    ).agg(
        F.avg("average_price").alias("average_price"),
        F.min("average_price").alias("observed_min_price"),
        F.max("average_price").alias("observed_max_price"),
        F.countDistinct("observation_id").alias("observation_count"),
        F.max("ingested_at").alias("last_ingested_at"),
    )
    series = Window.partitionBy("city", "product", "currency", "measurement_unit").orderBy("month")
    gold = (
        monthly.withColumn("previous_month_price", F.lag("average_price").over(series))
        .withColumn("monthly_change", F.col("average_price") - F.col("previous_month_price"))
        .withColumn(
            "monthly_change_pct",
            F.when(
                F.col("previous_month_price") > 0,
                F.col("monthly_change") / F.col("previous_month_price") * 100,
            ),
        )
    )
    gold.write.format("delta").mode("overwrite").partitionBy("month").save(
        f"{args.lakehouse}/gold/monthly_prices"
    )
    spark.stop()


if __name__ == "__main__":
    main()
