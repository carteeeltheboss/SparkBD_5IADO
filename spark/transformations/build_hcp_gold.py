"""Build HCP CPI trend facts and a descriptive Spark SQL analytical cube."""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--lakehouse", default="s3a://soukpulse/lakehouse")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("soukpulse-hcp-gold").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    silver = spark.read.format("delta").load(f"{args.lakehouse}/silver/hcp_observations")
    silver.createOrReplaceTempView("hcp_silver")
    trends = spark.sql(
        """
        WITH deduplicated AS (
          SELECT *,
                 ROW_NUMBER() OVER (
                   PARTITION BY observation_id ORDER BY ingested_at, ingestion_path
                 ) AS rn
          FROM hcp_silver
        ), series AS (
          SELECT observation_date AS month, city, category_code, category_label, category_level,
                 cpi_value, measurement_unit, observation_id, ingested_at,
                 LAG(cpi_value, 1) OVER (
                   PARTITION BY city, category_code ORDER BY observation_date
                 ) AS previous_month_cpi,
                 LAG(cpi_value, 12) OVER (
                   PARTITION BY city, category_code ORDER BY observation_date
                 ) AS previous_year_cpi
          FROM deduplicated WHERE rn = 1
        )
        SELECT *,
               100.0 * (cpi_value / previous_month_cpi - 1.0) AS mom_pct,
               100.0 * (cpi_value / previous_year_cpi - 1.0) AS yoy_pct
        FROM series
        """
    )
    trends.write.format("delta").mode("overwrite").partitionBy("month").save(
        f"{args.lakehouse}/gold/hcp_cpi_trends"
    )
    trends.createOrReplaceTempView("hcp_trends")
    cube = spark.sql(
        """
        SELECT month, city, category_level,
               COUNT(*) AS series_count,
               MIN(cpi_value) AS min_cpi,
               MAX(cpi_value) AS max_cpi,
               AVG(cpi_value) AS descriptive_unweighted_mean_cpi,
               GROUPING_ID(month, city, category_level) AS grouping_id
        FROM hcp_trends
        GROUP BY CUBE(month, city, category_level)
        """
    )
    cube.write.format("delta").mode("overwrite").save(f"{args.lakehouse}/gold/hcp_cpi_cube")
    spark.stop()


if __name__ == "__main__":
    main()
