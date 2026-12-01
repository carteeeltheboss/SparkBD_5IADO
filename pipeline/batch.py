"""Write the HCP workbook rows to batch Bronze once per CSV version."""

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pipeline.ingest import CSV, FIELDS
from soukpulse.profiling import sha256_file

if __name__ == "__main__":
    lakehouse = os.environ["LAKEHOUSE_URI"]
    spark = SparkSession.builder.appName("soukpulse-hcp-batch").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    rows = spark.read.option("header", True).csv(str(CSV.resolve()))
    bronze = (
        rows.withColumn("raw_record", F.to_json(F.struct(*FIELDS)))
        .withColumn("ingestion_path", F.lit("batch"))
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("source_file", F.input_file_name())
        .withColumn("kafka_topic", F.lit(None).cast("string"))
        .withColumn("kafka_partition", F.lit(None).cast("int"))
        .withColumn("kafka_offset", F.lit(None).cast("long"))
    )
    # Delta skips the same transaction if Airflow reruns this version of the file.
    (
        bronze.write.format("delta").mode("append")
        .option("txnAppId", f"hcp-batch-{sha256_file(CSV)}")
        .option("txnVersion", 0)
        .save(f"{lakehouse}/bronze/hcp_batch")
    )
    spark.stop()
