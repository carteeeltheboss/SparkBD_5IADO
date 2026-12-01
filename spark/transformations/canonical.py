"""Canonical Spark transformations shared by batch and streaming paths."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

TEXT_FIELDS = (
    "city",
    "product",
    "product_category",
    "currency",
    "measurement_unit",
    "source_system",
    "source_record_key",
    "provenance",
    "data_classification",
)

SILVER_COLUMNS = [
    "observation_date",
    "city",
    "product",
    "product_category",
    "currency",
    "measurement_unit",
    "average_price",
    "min_price",
    "max_price",
    "source_system",
    "source_record_key",
    "provenance",
    "data_classification",
    "raw_record",
    "ingestion_path",
    "ingested_at",
    "source_file",
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "quality_errors",
    "quality_passed",
    "observation_id",
]


def canonicalize(source: DataFrame, ingestion_path: str) -> DataFrame:
    """Map an already source-mapped frame into typed Silver candidates."""
    frame = source
    for field in TEXT_FIELDS:
        frame = frame.withColumn(field, F.trim(F.regexp_replace(F.col(field), r"\s+", " ")))

    frame = (
        frame.withColumn("currency", F.upper("currency"))
        .withColumn("observation_date", F.to_date("observation_date"))
        .withColumn(
            "average_price",
            F.regexp_replace("average_price", ",", ".").cast(DecimalType(18, 4)),
        )
        .withColumn("min_price", F.regexp_replace("min_price", ",", ".").cast(DecimalType(18, 4)))
        .withColumn("max_price", F.regexp_replace("max_price", ",", ".").cast(DecimalType(18, 4)))
        .withColumn("ingestion_path", F.lit(ingestion_path))
        .withColumn("ingested_at", F.coalesce(F.col("ingested_at"), F.current_timestamp()))
    )

    errors = F.array_compact(
        F.array(
            F.when(F.col("observation_date").isNull(), F.lit("invalid observation_date")),
            F.when(
                F.length(F.coalesce(F.col("city"), F.lit(""))) == 0,
                F.lit("city is required"),
            ),
            F.when(
                F.length(F.coalesce(F.col("product"), F.lit(""))) == 0,
                F.lit("product is required"),
            ),
            F.when(
                F.length(F.coalesce(F.col("measurement_unit"), F.lit(""))) == 0,
                F.lit("measurement_unit is required"),
            ),
            F.when(
                F.length(F.coalesce(F.col("currency"), F.lit(""))) == 0,
                F.lit("currency is required"),
            ),
            F.when(
                F.length(F.coalesce(F.col("source_system"), F.lit(""))) == 0,
                F.lit("source_system is required"),
            ),
            F.when(F.col("average_price").isNull(), F.lit("average_price is required or invalid")),
            F.when(F.col("average_price") <= 0, F.lit("average_price must be positive")),
            F.when(F.col("min_price") > F.col("average_price"), F.lit("min_price > average_price")),
            F.when(F.col("max_price") < F.col("average_price"), F.lit("max_price < average_price")),
        )
    )
    identity_parts = [
        F.lower(F.coalesce(F.col(name).cast("string"), F.lit("")))
        for name in (
            "source_system",
            "source_record_key",
            "observation_date",
            "city",
            "product",
            "measurement_unit",
            "currency",
            "average_price",
        )
    ]
    return (
        frame.withColumn("quality_errors", errors)
        .withColumn("quality_passed", F.size("quality_errors") == 0)
        .withColumn("observation_id", F.sha2(F.concat_ws("|", *identity_parts), 256))
    )


def merge_prices(spark: SparkSession, valid: DataFrame, target: str) -> None:
    valid.limit(0).write.format("delta").mode("ignore").save(target)
    valid.createOrReplaceTempView("synthetic_valid_prices")
    spark.sql(f"""
        MERGE INTO delta.`{target}` AS target
        USING synthetic_valid_prices AS source
        ON target.observation_id = source.observation_id
        WHEN NOT MATCHED THEN INSERT *
    """)
