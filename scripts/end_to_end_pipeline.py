from datetime import datetime, timedelta
from airflow import DAG
from airflow.models.param import Param
from airflow.providers.google.cloud.operators.dataproc import DataprocSubmitJobOperator
from airflow.operators.empty import EmptyOperator

# -------------------------------------------------------------------------
# 1. Configuration (Aligned with GCS sync paths, BigQuery datasets & region)
# -------------------------------------------------------------------------
PROJECT_ID = "project-437b3d91-7f41-4318-ad5"
REGION = "us-central1"  # Match where banking-ingest-cluster is provisioned
DATAPROC_CLUSTER = "banking-ingest-cluster"
TEMP_GCS_BUCKET = "gs://hack136/temp_bucket"

BRONZE_SCRIPT_URI = "gs://hack136/scripts/01_gcs_to_bronze_bg.py"
SILVER_SCRIPT_URI = "gs://hack136/scripts/02_bronze_to_silver.py"
GOLD_SCRIPT_URI = "gs://hack136/scripts/03_silver_to_gold.py"

BRONZE_DATASET = "hack136_ws01_bronze_dataset"
SILVER_DATASET = "hack136_ws01_silver_dataset"
GOLD_DATASET = "hack136_ws01_gold_dataset"

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}


def make_pyspark_job(script_uri: str, job_args: list[str]) -> dict:
    return {
        "reference": {"project_id": PROJECT_ID},
        "placement": {"cluster_name": DATAPROC_CLUSTER},
        "pyspark_job": {
            "main_python_file_uri": script_uri,
            "args": job_args,
        },
    }


with DAG(
    dag_id="bankeval_customer_transactions_medallion",
    default_args=default_args,
    description="Orchestrates Bronze -> Silver -> Gold PySpark jobs for BankEvalDB",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    params={
        "input_gcs_path": Param(
            default="gs://hack136/source_data/hack136_ws01_Source data_EvalDB_Day0_Interleaved.txt",
            type="string",
            description="GCS path/pattern for the batch extract",
        ),
        "run_tag": Param(
            default="day0",
            type="string",
            description="Batch label for tracking/auditing",
        ),
    },
    tags=["bankeval", "dataproc", "pyspark", "bronze-silver-gold"],
) as dag:

    start = EmptyOperator(task_id="start")

    bronze_ingest = DataprocSubmitJobOperator(
        task_id="bronze_ingest_interleaved_extract",
        region=REGION,
        project_id=PROJECT_ID,
        job=make_pyspark_job(
            script_uri=BRONZE_SCRIPT_URI,
            job_args=[
                "--input-path", "{{ params.input_gcs_path }}",
                "--project-id", PROJECT_ID,
                "--bronze-dataset", BRONZE_DATASET,
                "--temp-gcs-bucket", TEMP_GCS_BUCKET,
                "--run-tag", "{{ params.run_tag }}",
            ],
        ),
    )

    silver_transform = DataprocSubmitJobOperator(
        task_id="silver_validate_and_scd1_merge",
        region=REGION,
        project_id=PROJECT_ID,
        job=make_pyspark_job(
            script_uri=SILVER_SCRIPT_URI,
            job_args=[
                "--project-id", PROJECT_ID,
                "--bronze-dataset", BRONZE_DATASET,
                "--silver-dataset", SILVER_DATASET,
                "--temp-gcs-bucket", TEMP_GCS_BUCKET,
                "--run-tag", "{{ params.run_tag }}",
            ],
        ),
    )

    gold_kpis = DataprocSubmitJobOperator(
        task_id="gold_build_joined_and_kpis",
        region=REGION,
        project_id=PROJECT_ID,
        job=make_pyspark_job(
            script_uri=GOLD_SCRIPT_URI,
            job_args=[
                "--project-id", PROJECT_ID,
                "--silver-dataset", SILVER_DATASET,
                "--gold-dataset", GOLD_DATASET,
                "--temp-gcs-bucket", TEMP_GCS_BUCKET,
                "--run-tag", "{{ params.run_tag }}",
            ],
        ),
    )

    end = EmptyOperator(task_id="end")

    start >> bronze_ingest >> silver_transform >> gold_kpis >> end