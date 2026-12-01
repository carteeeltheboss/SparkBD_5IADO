"""Validate both Bronze paths and remove repeated observations within each path."""

import json
import os
import sys
from pathlib import Path

import great_expectations as gx

from pipeline.ingest import INDEX_BASE_YEAR, SOURCE_SYSTEM, UNIT

QUALITY_REPORT = Path(os.getenv("HCP_QUALITY_REPORT", "reports/quality/hcp_i4166_validation.json"))
FIELDS_TO_CHECK = [
    "observation_id", "observation_date", "city", "category_code", "category_label",
    "category_level", "cpi_value", "index_base_year", "measurement_unit", "source_system",
]


def validate_records(frame) -> None:
    context = gx.get_context(mode="ephemeral")
    source = context.data_sources.add_pandas("hcp")
    asset = source.add_dataframe_asset("bronze_observations")
    batch = asset.add_batch_definition_whole_dataframe("all_rows")
    suite = gx.ExpectationSuite(name="hcp_bronze_to_silver")
    for name in FIELDS_TO_CHECK:
        suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column=name))
    expectations = [
        gx.expectations.ExpectTableRowCountToBeBetween(min_value=1),
        gx.expectations.ExpectColumnValuesToMatchRegex(
            column="observation_id", regex=r"^[0-9a-f]{64}$"
        ),
        gx.expectations.ExpectColumnValuesToMatchRegex(
            column="observation_date", regex=r"^\d{4}-\d{2}-01$"
        ),
        gx.expectations.ExpectColumnValuesToBeBetween(
            column="cpi_value", min_value=0, strict_min=True, max_value=sys.float_info.max
        ),
        gx.expectations.ExpectColumnValuesToBeInSet(
            column="category_level", value_set=["overall", "division", "group", "class"]
        ),
        gx.expectations.ExpectColumnValuesToBeInSet(
            column="index_base_year", value_set=[INDEX_BASE_YEAR]
        ),
        gx.expectations.ExpectColumnValuesToBeInSet(column="measurement_unit", value_set=[UNIT]),
        gx.expectations.ExpectColumnValuesToBeInSet(
            column="source_system", value_set=[SOURCE_SYSTEM]
        ),
        gx.expectations.ExpectColumnValuesToBeUnique(column="observation_id"),
        gx.expectations.ExpectCompoundColumnsToBeUnique(
            column_list=["city", "category_code", "observation_date"]
        ),
    ]
    for expectation in expectations:
        suite.add_expectation(expectation)
    context.suites.add(suite)
    validation = gx.ValidationDefinition(name="hcp_validation", data=batch, suite=suite)
    context.validation_definitions.add(validation)
    result = validation.run(
        batch_parameters={"dataframe": frame},
        result_format={"result_format": "COMPLETE", "return_unexpected_index_query": False},
    )
    invalid = set()
    for check in result.results:
        invalid.update(check.result.pop("unexpected_index_list", []))
        check.result.pop("unexpected_list", None)
    report = result.to_json_dict()
    report["row_count"] = len(frame)
    report["accepted_row_count"] = len(frame) - len(invalid)
    report["quarantined_row_count"] = len(invalid)
    QUALITY_REPORT.parent.mkdir(parents=True, exist_ok=True)
    QUALITY_REPORT.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"Great Expectations: {report['accepted_row_count']:,} valid, {len(invalid):,} rejected.")
    if not result.success:
        if invalid:
            frame.loc[sorted(invalid)].to_csv(
                QUALITY_REPORT.with_name("hcp_quarantine.csv"), index=False
            )
        raise RuntimeError(f"Great Expectations failed. See {QUALITY_REPORT}")


if __name__ == "__main__":
    from pyspark.sql import SparkSession, Window
    from pyspark.sql import functions as F

    lakehouse = os.environ["LAKEHOUSE_URI"]
    spark = SparkSession.builder.appName("soukpulse-hcp-clean").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    batch = spark.read.format("delta").load(f"{lakehouse}/bronze/hcp_batch")
    stream = spark.read.format("delta").load(f"{lakehouse}/bronze/hcp_stream")
    stream = stream.withColumn("ingestion_path", F.lit("stream"))
    bronze = batch.unionByName(stream, allowMissingColumns=True)

    rows = bronze.drop("stream_batch_id")
    for name in FIELDS_TO_CHECK:
        value = F.trim(name)
        rows = rows.withColumn(name, F.when(F.length(value) > 0, value))
    rows = (
        rows.withColumn("observation_date", F.to_date("observation_date"))
        .withColumn("cpi_value", F.col("cpi_value").cast("double"))
        .withColumn("index_base_year", F.col("index_base_year").cast("int"))
    )
    # Identical replays are expected. Different values for one ID fail the quality gate.
    facts = rows.select(*FIELDS_TO_CHECK).withColumn(
        "observation_date", F.col("observation_date").cast("string")
    )
    values = facts.groupBy(*FIELDS_TO_CHECK).count().toPandas()
    receipts = int(values.pop("count").sum())
    print(f"Bronze receipts: {receipts:,}. Identical copies: {receipts - len(values):,}.")
    validate_records(values)

    repeat = Window.partitionBy("ingestion_path", "observation_id").orderBy(
        "ingested_at", "kafka_partition", "kafka_offset"
    )
    silver = (
        rows.withColumn("row_number", F.row_number().over(repeat))
        .filter("row_number = 1")
        .drop("row_number")
        .withColumn("quality_errors", F.array().cast("array<string>"))
        .withColumn("quality_passed", F.lit(True))
    )
    silver.write.format("delta").mode("overwrite").option("overwriteSchema", True).save(
        f"{lakehouse}/silver/hcp_observations"
    )
    spark.stop()
