#!/usr/bin/env bash
set -euo pipefail

PROJECT_ID="${GOOGLE_CLOUD_PROJECT:-project-437b3d91-7f41-4318-ad5}"
REGION="us-central1"
CLUSTER_NAME="banking-ingest-cluster"
TEMP_BUCKET="dataproc-temp-${PROJECT_ID}-${REGION}"

# Ensure required APIs are enabled
gcloud services enable dataproc.googleapis.com compute.googleapis.com storage.googleapis.com bigquery.googleapis.com --project="${PROJECT_ID}"

# Ensure temp bucket exists
gcloud storage buckets create "gs://${TEMP_BUCKET}" \
  --project="${PROJECT_ID}" \
  --location="${REGION}" \
  --uniform-bucket-level-access || true

# Grant BigQuery access to the default Compute Engine service account used by Dataproc
PROJECT_NUMBER="$(gcloud projects describe "${PROJECT_ID}" --format="value(projectNumber)")"
SA_EMAIL="${PROJECT_NUMBER}-compute@developer.gserviceaccount.com"

gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/bigquery.dataEditor" --quiet
gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/bigquery.jobUser" --quiet

# Replace existing cluster if recreating with JupyterLab + cloud-platform scope
gcloud dataproc clusters delete "${CLUSTER_NAME}" \
  --project="${PROJECT_ID}" \
  --region="${REGION}" \
  --quiet || true

# Create Dataproc cluster with JupyterLab + Component Gateway
gcloud dataproc clusters create "${CLUSTER_NAME}" \
  --project="${PROJECT_ID}" \
  --region="${REGION}" \
  --enable-component-gateway \
  --optional-components="JUPYTER" \
  --image-version="2.2-debian12" \
  --master-machine-type="n2-standard-4" \
  --master-boot-disk-size="100GB" \
  --num-workers="2" \
  --worker-machine-type="n2-standard-4" \
  --worker-boot-disk-size="100GB" \
  --bucket="${TEMP_BUCKET}" \
  --scopes="cloud-platform" \
  --max-idle="30m"