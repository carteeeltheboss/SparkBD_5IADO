"""Executable HCP batch workflow; the independent streaming service is not scheduled here."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

DEFAULT_ARGS = {
    "owner": "soukpulse-team",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="soukpulse_batch_pipeline",
    description="Profile-gated historical path and Gold refresh",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 11, 15),
    schedule=None,
    catchup=False,
    tags=["soukpulse", "hcp", "batch"],
) as dag:
    check_hcp_files = BashOperator(
        task_id="check_hcp_files",
        bash_command=(
            "test -s /opt/soukpulse/data/raw/hcp/i_i4166_data.xlsx && "
            "test -s /opt/soukpulse/data/raw/hcp/i_i4166_metadata.xlsx"
        ),
    )
    normalize_hcp = BashOperator(
        task_id="normalize_hcp",
        bash_command=("cd /opt/soukpulse && python3 scripts/ingest_hcp_excel.py"),
    )
    validate_hcp = BashOperator(
        task_id="great_expectations_gate",
        bash_command=(
            "cd /opt/soukpulse && GX_ANALYTICS_ENABLED=false "
            "python3 scripts/validate_hcp_quality.py"
        ),
    )
    batch_to_silver = BashOperator(
        task_id="batch_to_silver",
        bash_command=(
            "cd /opt/soukpulse && "
            "/opt/spark/bin/spark-submit "
            "spark/batch/hcp_to_silver.py "
            "--input data/generated/hcp/hcp_i4166_canonical.csv "
            "--quality-report reports/quality/hcp_i4166_validation.json"
        ),
    )
    build_gold = BashOperator(
        task_id="build_gold",
        bash_command=(
            "cd /opt/soukpulse && "
            "/opt/spark/bin/spark-submit "
            "spark/transformations/build_hcp_gold.py"
        ),
    )
    train_hcp_model = BashOperator(
        task_id="train_hcp_model",
        bash_command=(
            "cd /opt/soukpulse && MLFLOW_TRACKING_URI=http://mlflow:5000 "
            "/opt/spark/bin/spark-submit ml/training/train_hcp_cpi.py"
        ),
    )
    report_status = BashOperator(
        task_id="report_status",
        bash_command=(
            "python3 -c \"import json; "
            "p=json.load(open('/opt/soukpulse/reports/quality/"
            "hcp_i4166_validation.json')); "
            "assert p['success']; print('HCP batch pipeline complete')\""
        ),
    )
    (
        check_hcp_files
        >> normalize_hcp
        >> validate_hcp
        >> batch_to_silver
        >> build_gold
        >> train_hcp_model
        >> report_status
    )
