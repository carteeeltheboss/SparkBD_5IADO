"""Leakage-safe next-month HCP CPI baseline and Spark MLlib GBT workflow."""

from __future__ import annotations

import argparse
import json
import math
import os
import time
import urllib.error
import urllib.request

from pyspark.ml import Pipeline
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def _mlflow_request(base: str, path: str, payload: dict | None = None) -> dict:
    data = None if payload is None else json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(
        f"{base.rstrip('/')}{path}",
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST" if payload is not None else "GET",
    )
    with urllib.request.urlopen(request, timeout=15) as response:
        return json.loads(response.read().decode("utf-8"))


def log_mlflow(metrics: dict[str, float], parameters: dict[str, str]) -> str:
    base = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
    name = os.getenv("MLFLOW_EXPERIMENT_NAME", "soukpulse-hcp-cpi")
    try:
        experiment = _mlflow_request(
            base, f"/api/2.0/mlflow/experiments/get-by-name?experiment_name={name}"
        )["experiment"]
    except urllib.error.HTTPError as exc:
        if exc.code != 404:
            raise
        experiment_id = _mlflow_request(base, "/api/2.0/mlflow/experiments/create", {"name": name})[
            "experiment_id"
        ]
        experiment = {"experiment_id": experiment_id}
    started = int(time.time() * 1000)
    run = _mlflow_request(
        base,
        "/api/2.0/mlflow/runs/create",
        {
            "experiment_id": experiment["experiment_id"],
            "start_time": started,
            "run_name": f"hcp-cpi-gbt-{started}",
            "tags": [{"key": "project", "value": "SoukPulse"}],
        },
    )["run"]
    run_id = run["info"]["run_id"]
    timestamp = int(time.time() * 1000)
    _mlflow_request(
        base,
        "/api/2.0/mlflow/runs/log-batch",
        {
            "run_id": run_id,
            "metrics": [
                {"key": key, "value": float(value), "timestamp": timestamp, "step": 0}
                for key, value in metrics.items()
            ],
            "params": [{"key": key, "value": value} for key, value in parameters.items()],
        },
    )
    _mlflow_request(
        base,
        "/api/2.0/mlflow/runs/update",
        {"run_id": run_id, "status": "FINISHED", "end_time": int(time.time() * 1000)},
    )
    return run_id


def evaluate(frame, prediction_column: str) -> tuple[float, float]:
    error = F.col(prediction_column) - F.col("label")
    result = frame.agg(F.avg(F.abs(error)), F.sqrt(F.avg(error * error))).first()
    return float(result[0]), float(result[1])


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--lakehouse", default=os.environ.get("LAKEHOUSE_URI",
                                                             "s3a://soukpulse/lakehouse"))
    parser.add_argument("--train-end", default="2024-08-01")
    parser.add_argument("--validation-end", default="2025-08-01")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("soukpulse-hcp-cpi-ml").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    trends = (
        spark.read.format("delta")
        .load(f"{args.lakehouse}/gold/hcp_cpi_trends")
        .withColumnRenamed("month", "observation_date")
        .filter(F.col("category_level").isin("overall", "division"))
    )
    window = Window.partitionBy("city", "category_code").orderBy("observation_date")
    rolling3 = window.rowsBetween(-2, 0)
    rolling12 = window.rowsBetween(-11, 0)
    featured = (
        trends.withColumn("target_month", F.add_months("observation_date", 1))
        .withColumn("next_observed_month", F.lead("observation_date", 1).over(window))
        .withColumn("first_feature_month", F.lag("observation_date", 11).over(window))
        .withColumn("label", F.lead("cpi_value", 1).over(window))
        .withColumn("lag_1", F.col("cpi_value"))
        .withColumn("lag_2", F.lag("cpi_value", 1).over(window))
        .withColumn("lag_3", F.lag("cpi_value", 2).over(window))
        .withColumn("lag_12", F.lag("cpi_value", 11).over(window))
        .withColumn("rolling_mean_3", F.avg("cpi_value").over(rolling3))
        .withColumn("rolling_mean_12", F.avg("cpi_value").over(rolling12))
        .withColumn("month_sin", F.sin(F.month("target_month") * F.lit(2 * math.pi / 12)))
        .withColumn("month_cos", F.cos(F.month("target_month") * F.lit(2 * math.pi / 12)))
        .filter(
            (F.col("next_observed_month") == F.col("target_month"))
            & (F.col("first_feature_month") == F.add_months("observation_date", -11))
        )
    ).cache()
    train = featured.filter(F.col("target_month") <= F.lit(args.train_end).cast("date"))
    validation = featured.filter(
        (F.col("target_month") > F.lit(args.train_end).cast("date"))
        & (F.col("target_month") <= F.lit(args.validation_end).cast("date"))
    )
    test = featured.filter(F.col("target_month") > F.lit(args.validation_end).cast("date"))
    train_count, validation_count, test_count = train.count(), validation.count(), test.count()
    if min(train_count, validation_count, test_count) == 0:
        raise RuntimeError("one temporal split is empty")

    baseline_mae, baseline_rmse = evaluate(test.withColumn("baseline", F.col("lag_1")), "baseline")
    city_indexer = StringIndexer(inputCol="city", outputCol="city_index", handleInvalid="keep")
    category_indexer = StringIndexer(
        inputCol="category_code", outputCol="category_index", handleInvalid="keep"
    )
    encoder = OneHotEncoder(
        inputCols=["city_index", "category_index"],
        outputCols=["city_vector", "category_vector"],
        handleInvalid="keep",
    )
    numeric = [
        "lag_1",
        "lag_2",
        "lag_3",
        "lag_12",
        "rolling_mean_3",
        "rolling_mean_12",
        "month_sin",
        "month_cos",
    ]
    assembler = VectorAssembler(
        inputCols=[*numeric, "city_vector", "category_vector"], outputCol="features"
    )
    regressor = GBTRegressor(
        labelCol="label", featuresCol="features", maxIter=30, maxDepth=5, seed=2026
    )
    pipeline = Pipeline(stages=[city_indexer, category_indexer, encoder, assembler, regressor])
    model = pipeline.fit(train)
    validation_predictions = model.transform(validation)
    test_predictions = model.transform(test).cache()
    validation_mae, validation_rmse = evaluate(validation_predictions, "prediction")
    model_mae, model_rmse = evaluate(test_predictions, "prediction")
    metrics = {
        "validation_mae": validation_mae,
        "validation_rmse": validation_rmse,
        "test_mae": model_mae,
        "test_rmse": model_rmse,
        "baseline_test_mae": baseline_mae,
        "baseline_test_rmse": baseline_rmse,
    }
    params = {
        "target": "next_month_cpi_index",
        "scope": "HCP overall and divisions; all 19 geographies",
        "split_strategy": "time_based",
        "train_end": args.train_end,
        "validation_end": args.validation_end,
        "algorithm": "Spark MLlib GBTRegressor",
        "train_rows": str(train_count),
        "validation_rows": str(validation_count),
        "test_rows": str(test_count),
    }
    model.write().overwrite().save(f"{args.lakehouse}/models/hcp_cpi_gbt")
    (
        test_predictions.select(
            "target_month",
            "city",
            "category_code",
            "category_label",
            "label",
            F.col("lag_1").alias("baseline_prediction"),
            "prediction",
        )
        .write.format("delta")
        .mode("overwrite")
        .save(f"{args.lakehouse}/gold/hcp_cpi_predictions")
    )
    run_id = log_mlflow(metrics, params)
    print(json.dumps({"mlflow_run_id": run_id, "metrics": metrics, "params": params}, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
