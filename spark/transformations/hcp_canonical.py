"""Shared typed HCP CPI transformation and cross-path Delta reconciliation."""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

HCP_FIELDS = [
    "observation_id",
    "observation_date",
    "city",
    "category_code",
    "category_label",
    "category_level",
    "cpi_value",
    "index_base_year",
    "measurement_unit",
    "source_system",
    "source_record_key",
    "source_period",
    "source_category",
    "provenance",
    "replay_classification",
]

SILVER_FIELDS = HCP_FIELDS + [
    "raw_record",
    "ingestion_path",
    "ingested_at",
    "source_file",
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "quality_errors",
    "quality_passed",
]


def canonicalize_hcp(source: DataFrame, ingestion_path: str) -> DataFrame:
    frame = (
        source.withColumn("observation_date", F.to_date("observation_date"))
        .withColumn("cpi_value", F.col("cpi_value").cast("double"))
        .withColumn("index_base_year", F.col("index_base_year").cast("integer"))
        .withColumn("ingestion_path", F.lit(ingestion_path))
        .withColumn("ingested_at", F.coalesce("ingested_at", F.current_timestamp()))
    )
    errors = F.array_compact(
        F.array(
            F.when(F.col("observation_id").isNull(), F.lit("observation_id is required")),
            F.when(F.col("observation_date").isNull(), F.lit("invalid observation_date")),
            F.when(F.length(F.trim("city")) == 0, F.lit("city is required")),
            F.when(F.length(F.trim("category_code")) == 0, F.lit("category_code is required")),
            F.when(F.length(F.trim("category_label")) == 0, F.lit("category_label is required")),
            F.when(
                ~F.col("category_level").isin("overall", "division", "group", "class"),
                F.lit("invalid category_level"),
            ),
            F.when(
                F.col("cpi_value").isNull() | (F.col("cpi_value") <= 0),
                F.lit("cpi_value must be numeric and positive"),
            ),
            F.when(F.col("index_base_year") != 2017, F.lit("index_base_year must be 2017")),
            F.when(
                F.col("measurement_unit") != "INDEX_BASE_100_2017",
                F.lit("invalid measurement_unit"),
            ),
            F.when(F.col("source_system") != "HCP_I4166", F.lit("invalid source_system")),
        )
    )
    return (
        frame.withColumn("quality_errors", errors)
        .withColumn("quality_passed", F.size("quality_errors") == 0)
        .select(*SILVER_FIELDS)
    )


def merge_hcp_silver(spark: SparkSession, valid: DataFrame, target: str) -> None:
    unique = valid.dropDuplicates(["observation_id"])
    if DeltaTable.isDeltaTable(spark, target):
        (
            DeltaTable.forPath(spark, target)
            .alias("target")
            .merge(unique.alias("source"), "target.observation_id = source.observation_id")
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        unique.write.format("delta").mode("overwrite").save(target)
