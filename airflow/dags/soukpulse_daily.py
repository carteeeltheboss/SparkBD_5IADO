"""Run the two HCP ingestion paths, then publish and evaluate the results."""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="soukpulse_batch_pipeline",
    description="HCP Excel and Kafka replay to Gold analytics and MLflow",
    start_date=datetime(2026, 11, 15),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
) as dag:
    spark_submit = "/opt/spark/bin/spark-submit"
    steps = [
        ("read_excel", "python3 -m pipeline.ingest"),
        ("batch_to_bronze", f"{spark_submit} pipeline/batch.py"),
        ("kafka_to_bronze", f"{spark_submit} pipeline/stream.py"),
        ("validate_and_clean", f"{spark_submit} pipeline/clean.py"),
        ("build_gold", f"{spark_submit} pipeline/analytics.py"),
        ("train_and_evaluate", f"{spark_submit} pipeline/train.py"),
    ]
    previous = None
    for name, command in steps:
        task = BashOperator(task_id=name, bash_command=command, cwd="/opt/soukpulse")
        if previous is not None:
            previous >> task
        previous = task
