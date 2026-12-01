"""Verify the installed HCP workbook made it through both paths and into Gold."""

import json
import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

if __name__ == "__main__":
    lakehouse = os.environ["LAKEHOUSE_URI"]
    profile = Path("data/generated/hcp/hcp_i4166_profile.json")
    profile_data = json.loads(profile.read_text(encoding="utf-8"))
    expected = profile_data["row_count"]
    quality = Path("reports/quality/hcp_i4166_validation.json")
    report = json.loads(quality.read_text(encoding="utf-8"))
    assert report["success"] and report["accepted_row_count"] == expected, report

    spark = SparkSession.builder.appName("soukpulse-hcp-check").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    tables = {
        "batch": "bronze/hcp_batch",
        "stream": "bronze/hcp_stream",
        "silver": "silver/hcp_observations",
        "trends": "gold/hcp_cpi_trends",
        "cube": "gold/hcp_cpi_cube",
        "predictions": "gold/hcp_cpi_predictions",
    }
    counts = {}
    for name, path in tables.items():
        frame = spark.read.format("delta").load(f"{lakehouse}/{path}")
        if name in {"batch", "stream", "silver", "trends"}:
            totals = [F.count("*").alias("rows"), F.countDistinct("observation_id").alias("ids")]
            if name == "stream":
                offsets = F.countDistinct("kafka_topic", "kafka_partition", "kafka_offset")
                totals.append(offsets.alias("offsets"))
            if name == "silver":
                pairs = F.countDistinct("observation_id", "ingestion_path")
                totals.append(pairs.alias("path_ids"))
            if name == "trends":
                totals.append(F.count_if(F.col("seen_batch") & F.col("seen_stream")).alias("both"))
            result = frame.agg(*totals).first().asDict()
            assert result["ids"] == expected, (name, result)
            if name == "trends":
                assert result["rows"] == expected, (name, result)
            if name == "silver":
                assert result["rows"] == result["path_ids"] == 2 * expected, (name, result)
            if name == "stream":
                assert result["rows"] == result["offsets"], (name, result)
            if name == "trends":
                assert result["both"] == expected, (name, result)
        elif name == "cube":
            frame.createOrReplaceTempView("hcp_cube")
            total = spark.sql("SELECT series_count FROM hcp_cube WHERE grouping_id = 7").first()
            assert total.series_count == expected, total
            month = profile_data["date_max"]
            national = spark.sql(
                """
                SELECT series_count, min_cpi, max_cpi
                FROM hcp_cube
                WHERE grouping_id = 0 AND month = CAST(:month AS DATE)
                  AND city = 'National' AND category_level = 'overall'
                """,
                args={"month": month},
            ).first()
            assert national.series_count == 1 and national.min_cpi == national.max_cpi, national
            result = {
                "rows": frame.count(), "national_month": month, "national_cpi": national.min_cpi
            }
        else:
            result = {"rows": frame.count()}
            assert result["rows"] > 0, (name, result)
        counts[name] = result
    print(json.dumps(counts, indent=2))
    spark.stop()
