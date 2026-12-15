# BankEvalDB Medallion Data Pipeline (`hack136-banking-pipeline`)

End-to-end data engineering pipeline on Google Cloud Platform that ingests interleaved banking extracts (`ACCOUNTS`, `CUSTOMERS`, `TRANSACTIONS`) from Cloud Storage, processes them across **Bronze -> Silver -> Gold** layers using PySpark on Dataproc, orchestrates execution with Cloud Composer (`hack136`), and automates deployment via Cloud Build (`cloudbuild.yaml`) on every push to `main`.

## Repository Structure

```text
├── cloudbuild.yaml                    # Syncs scripts/DAGs to GCS & triggers Composer DAG
├── scripts/
│   ├── 01_gcs_to_bronze_bg.py         # PySpark parser for interleaved HDR/FTR files -> Bronze
│   ├── 02_bronze_to_silver.py         # Type casting, validation & SCD Type 1 -> Silver
│   ├── 03_silver_to_gold.py           # Joined transactions & GBP KPIs -> Gold
│   ├── create_cluster.sh              # Dataproc cluster provisioning & IAM setup
│   ├── create_composer.sh             # Cloud Composer provisioning & IAM setup
│   └── end_to_end_pipeline.py         # Airflow DAG (`bankeval_customer_transactions_medallion`)
├── source_data_files/                 # Sample interleaved extract files
└── usecase/                           # Use-case notes and reference specs


GCP Configuration
Project: project-437b3d91-7f41-4318-ad5
GCS Bucket: gs://hack136
Dataproc Cluster: banking-ingest-cluster (us-central1)
Cloud Composer: hack136 (us-east4)
Airflow DAG ID: bankeval_customer_transactions_medallion
BigQuery Datasets: hack136_ws01_bronze_dataset, hack136_ws01_silver_dataset, hack136_ws01_gold_dataset

Pipeline Flow
Cloud Build (main push): Copies scripts/*.py to gs://hack136/scripts/, syncs scripts/end_to_end_pipeline.py (and any dags/ files) to the Composer DAGs bucket, and triggers bankeval_customer_transactions_medallion.
Bronze (01_gcs_to_bronze_bg.py): Splits interleaved HDR|<ENTITY> / FTR|RECORDCOUNT|<N> records into accounts, customers, and transactions tables with _source_file and _ingested_at.
Silver (02_bronze_to_silver.py): Applies schema typing, validation, and SCD Type 1 updates.
Gold (03_silver_to_gold.py): Builds joined transaction tables and GBP KPIs.

Manual Trigger (Day 1 / Replay)
Bash
gcloud composer environments run hack136 \
  --project=project-437b3d91-7f41-4318-ad5 \
  --location=us-east4 \
  dags trigger -- bankeval_customer_transactions_medallion \
  --conf '{"input_gcs_path":"gs://hack136/source_data/hack136_ws01_Source data_EvalDB_Day1_Interleaved.txt","run_tag":"day1"}'
