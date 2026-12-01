"""Build HCP CPI trend facts and a descriptive Spark SQL analytical cube."""

from __future__ import annotations

import os
from pathlib import Path

from pyspark.sql import Observation, SparkSession
from pyspark.sql import functions as F


def main() -> None:
    lakehouse = os.environ["LAKEHOUSE_URI"]
    spark = SparkSession.builder.appName("soukpulse-hcp-gold").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    silver = spark.read.format("delta").load(f"{lakehouse}/silver/hcp_observations")
    silver.createOrReplaceTempView("hcp_silver")
    trends = spark.sql(
        """
        WITH sources AS (
          SELECT *,
                 MAX(ingestion_path = 'batch') OVER same_id AS seen_batch,
                 MAX(ingestion_path = 'stream') OVER same_id AS seen_stream,
                 ROW_NUMBER() OVER (PARTITION BY observation_id ORDER BY ingestion_path) AS rank
          FROM hcp_silver
          WINDOW same_id AS (PARTITION BY observation_id)
        ), series AS (
          SELECT observation_date AS month, city, category_code, category_label, category_level,
                 cpi_value, measurement_unit, observation_id, ingested_at, seen_batch, seen_stream,
                 LAG(observation_date, 1) OVER history AS previous_month,
                 LAG(observation_date, 12) OVER history AS previous_year,
                 LAG(cpi_value, 1) OVER history AS previous_month_cpi,
                 LAG(cpi_value, 12) OVER history AS previous_year_cpi
          FROM sources
          WHERE rank = 1
          WINDOW history AS (PARTITION BY city, category_code ORDER BY observation_date)
        )
        SELECT month, city, category_code, category_label, category_level, cpi_value,
               measurement_unit, observation_id, ingested_at, seen_batch, seen_stream,
               previous_month_cpi, previous_year_cpi,
               CASE WHEN previous_month = add_months(month, -1)
                    THEN 100.0 * (cpi_value / previous_month_cpi - 1.0) END AS mom_pct,
               CASE WHEN previous_year = add_months(month, -12)
                    THEN 100.0 * (cpi_value / previous_year_cpi - 1.0) END AS yoy_pct
        FROM series
        """
    ).cache()
    totals = Observation("gold_totals")
    observed = trends.observe(
        totals, F.count("*").alias("rows"),
        F.count_if(F.col("seen_batch") & F.col("seen_stream")).alias("both"),
    )
    observed.write.format("delta").mode("overwrite").option("overwriteSchema", True).save(
        f"{lakehouse}/gold/hcp_cpi_trends"
    )
    counts = totals.get
    print(f"Gold: {counts['rows']:,} observations, {counts['both']:,} present in both paths.")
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
    cube.write.format("delta").mode("overwrite").save(f"{lakehouse}/gold/hcp_cpi_cube")

    # Publish the overall and division series for the local business dashboard.
    dashboard = spark.sql("""
        SELECT city, category_code, category_label,
               sort_array(collect_list(struct(month, cpi_value, mom_pct, yoy_pct))) AS points
        FROM hcp_trends
        WHERE category_level IN ('overall', 'division')
        GROUP BY city, category_code, category_label
    """)
    output = Path("data/generated/hcp/dashboard.json")
    staged = output.with_suffix(".tmp")
    staged.write_text("[" + ",".join(dashboard.toJSON().collect()) + "]", encoding="utf-8")
    staged.replace(output)
    print(f"Gold trends, Spark SQL cube and business dashboard data written to {output}")
    spark.stop()


if __name__ == "__main__":
    main()
