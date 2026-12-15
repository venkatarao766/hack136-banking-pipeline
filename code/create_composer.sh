PROJECT_ID="project-437b3d91-7f41-4318-ad5"
REGION="us-east4"
ENV_NAME="hack136"

# Check environment state, Airflow URI, and DAGs bucket
gcloud composer environments describe "${ENV_NAME}" \
  --project="${PROJECT_ID}" \
  --location="${REGION}" \
  --format="yaml(state,config.airflowUri,config.dagGcsPrefix,config.softwareConfig.imageVersion)"

# List DAGs currently in the environment
gcloud composer environments run "${ENV_NAME}" \
  --project="${PROJECT_ID}" \
  --location="${REGION}" \
  dags list --

# Import your DAG from the earlier turn
gcloud composer environments storage dags import \
  --environment="${ENV_NAME}" \
  --project="${PROJECT_ID}" \
  --location="${REGION}" \
  --source="dags/banking_interleaved_pipeline.py"