# IAM Insights — GCP Identity Analytics Pipeline

**An end-to-end data engineering pipeline for identity and access management (IAM) security analytics, built using Google Cloud, PySpark, BigQuery, and GitHub Actions.**

## 1. Project Overview

Enterprise identity and access management systems produce events across authentication services, directories, access governance platforms, and business applications. Investigating identity-related risks requires consolidating these events into a consistent analytical view.

This project implements a cloud-based data pipeline that ingests synthetic IAM events, transforms them into structured analytical datasets, and generates findings across **22 identity-security analytics outputs**.

The pipeline combines:

- **Google Cloud Pub/Sub** for event ingestion.
- **Google Cloud Storage** for deduplicated Parquet storage.
- **Dataproc Serverless with PySpark** for distributed transformation and detection logic.
- **BigQuery** for storing and querying consolidated identity analytics.
- **GitHub Actions** for controlled, manually triggered pipeline execution.

The architecture is designed for reproducibility, inspectable detection logic, and cost-conscious experimentation without continuously running infrastructure.

This repository contains the **data engineering and analytics layer** of the broader [IAM Insights project](https://sasidharmeka.github.io/iam-insights/). The conversational AI application, governed query tools, and agent evaluation components are maintained separately in [multi-agent-iam-demo](https://github.com/sasidharmeka/multi-agent-iam-demo).

## 2. Data Pipeline Architecture

```text
Six Synthetic IAM Data Sources
             |
             v
     Event Producer
             |
             v
      Google Pub/Sub
             |
             v
     Ingestion Consumer
       - Deduplication
       - Parquet conversion
       - Upload verification
             |
             v
     Google Cloud Storage
       - Source-organized
         Parquet datasets
             |
             v
    Dataproc Serverless
         PySpark
       - Explicit schemas
       - Data transformation
       - 22 analytics outputs
             |
             v
          BigQuery
       - Risk findings
       - Identity timelines
       - Behavioral signals
       - Risk scores
```

The ingestion and processing stages are executed through a manually triggered GitHub Actions workflow.

### Ingestion

The producer validates the six included synthetic CSV datasets before publishing events to Pub/Sub.

The consumer processes incoming messages, deduplicates records, and writes Parquet files to Google Cloud Storage. Messages are acknowledged only after the corresponding uploads succeed.

### Transformation and Analytics

A consolidated Dataproc Serverless PySpark batch:

- Reads the Parquet datasets from Cloud Storage.
- Applies explicit source schemas.
- Deduplicates source event identifiers.
- Performs identity-security transformations and detection logic.
- Writes the resulting analytical tables to BigQuery.

The pipeline overwrites current result tables rather than continuously appending results, helping prevent duplicate findings during repeated runs.

## 3. Identity Security Analytics

The pipeline generates 22 BigQuery outputs covering several categories of IAM-related risk.

| Category | Example analytics |
|---|---|
| Authentication security | MFA bypass, impossible travel, impossible login events |
| Privilege governance | Privilege escalation without requests, role drift, stale access |
| Identity lifecycle | Orphaned users, orphaned events, identity timelines |
| Access anomalies | Shadow access, rejected-but-executed requests, suspicious approver behavior |
| Behavioral analytics | Unusual activity sequences, anomalous data transfers, AD group churn |
| Consolidated findings | Risk scores and additional identity-risk summaries |

The complete output set is:

```text
impossible_login_anomalies
mfa_bypass_events
mfa_bypass_events_all_apps
impossible_travel_events
privilege_escalation_without_request
ad_volume_spikes
rejected_but_executed
high_risk_sequence
excessive_data_transferred
role_drift
stale_access
multi_app_single_session
mfa_drift
suspicious_approver_behavior
ad_group_churn_rate
orphan_event_detection
orphan_user_detection
cleanest_users
shadow_access_events
risk_scores
identity_timelines
suspicious_time_warp
```

Each output includes metadata such as the detection name, deterministic finding identifier, event date, pipeline run identifier, and detection timestamp.

**Important limitation:** These are rule-based analytical findings generated using synthetic data. The project does not claim independently validated detection accuracy or proven effectiveness in a production enterprise environment.

## 4. Workflow Execution

The pipeline is operated through a manually triggered GitHub Actions workflow:

`.github/workflows/run-pipeline.yaml`

Three execution modes are available:

| Operation | Description |
|---|---|
| `validate-only` | Runs compilation, linting, and tests without accessing Google Cloud |
| `ingestion-only` | Runs Pub/Sub ingestion and Parquet storage without Spark processing |
| `full-pipeline` | Executes ingestion, one Dataproc Serverless Spark batch, and BigQuery writes |

The recommended execution sequence is:

1. Run `validate-only` to verify the code and tests.
2. Run `ingestion-only` to verify event ingestion and Parquet storage.
3. Run `full-pipeline` to execute the complete analytical workflow.

The workflow does not execute automatically on code pushes, pull requests, or a recurring schedule.

## 5. Google Cloud Configuration

The pipeline uses GitHub Environment variables rather than hardcoded project-specific configuration.

Create a GitHub Environment, such as `dev`, and configure:

| Variable | Purpose |
|---|---|
| `GCP_PROJECT_ID` | Google Cloud project identifier |
| `BUCKET_NAME` | Cloud Storage bucket for Parquet datasets |
| `BQ_DATASET` | Target BigQuery dataset |
| `DATAPROC_SERVICE_ACCOUNT` | Service account used by the Spark batch |
| `GCP_REGION` | Google Cloud region; defaults to `us-central1` |

### Authentication

The workflow supports two authentication configurations:

**Option 1 — Workload Identity Federation**

Configure:

- `WIF_PROVIDER`
- `DEPLOY_SERVICE_ACCOUNT`

This enables keyless authentication through a configured GitHub-to-Google-Cloud trust relationship.

**Option 2 — Service account key**

Configure the `GCP_SA_KEY` GitHub Environment secret with the contents of the service account JSON key.

Do not commit service account keys to the repository. For shared or production environments, separate deployment and runtime identities and apply least-privilege permissions.

Ensure that Cloud Storage, the Dataproc batch, and BigQuery are configured in compatible locations.

## 6. Cost-Conscious Design

The implementation intentionally avoids continuously running orchestration infrastructure.

Its operational safeguards include:

- Manually initiated cloud execution.
- Separate validation and ingestion modes.
- A single Dataproc Serverless batch per full run.
- A maximum of two dynamically allocated Spark executors.
- A 30-minute Dataproc batch TTL.
- A 45-minute GitHub workflow wait limit.
- A one-day Pub/Sub unacknowledged-message retention period.
- A 30-day object lifecycle policy for newly created storage buckets.
- No always-on virtual machines or persistent orchestration services.

The repository does not require Cloud Composer, Airflow, Cloud Run, Cloud Scheduler, Docker images, or Google Cloud Workflows.

**Cost limitation:** Runtime limits reduce the potential for uncontrolled compute usage but do not guarantee a fixed cost. Cloud pricing, retries, retained resources, and other billing-account usage can affect charges.

Google Cloud budget alerts should be configured before executing the full pipeline.

## 7. Local Development and Validation

The repository includes a local development and testing workflow.

For macOS:

```bash
brew install python@3.12 openjdk@17

export PATH="$(brew --prefix openjdk@17)/bin:${PATH}"

export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"

python3.12 -m venv .venv
source .venv/bin/activate

python -m pip install --upgrade pip
python -m pip install -r requirements-dev.txt

python -m compileall -q .
ruff check .
pytest -q
```

The pipeline also supports a local Spark dry run against previously prepared Parquet files, without writing to BigQuery:

```bash
spark-submit spark_job/spark_transformation_job.py \
  --env=dev \
  --input_root=file:///absolute/path/to/source \
  --bq_project=local-project \
  --bq_dataset=iam_data_dev \
  --run_id=local-001 \
  --dry_run
```

GitHub Actions handles cloud resource configuration and batch submission for the end-to-end cloud workflow.

## 8. Repository Structure

```text
IAM_NEW_1/
|
|-- .github/
|   └── workflows/
|       └── run-pipeline.yaml
|
|-- config/
|   └── gcs-lifecycle.json
|
|-- data/
|   └── Synthetic IAM source datasets
|
|-- producer.py
|-- consumer.py
|-- ingest.py
|-- pipeline_config.py
|
|-- spark_job/
|   |-- schemas.py
|   |-- detections.py
|   └── spark_transformation_job.py
|
|-- tests/
|
|-- requirements.txt
|-- requirements-dev.txt
|-- pyproject.toml
└── README.md
```

### Key Components

**`producer.py`** — Validates synthetic source datasets and publishes events to Pub/Sub.

**`consumer.py`** — Consumes messages, deduplicates records, writes Parquet datasets to Cloud Storage, and acknowledges successfully processed messages.

**`ingest.py`** — Coordinates the bounded ingestion workflow.

**`pipeline_config.py`** — Defines source configurations, input files, identifiers, and required columns.

**`spark_job/schemas.py`** — Defines explicit Spark schemas for the source datasets.

**`spark_job/detections.py`** — Contains the identity-risk detection logic.

**`spark_job/spark_transformation_job.py`** — Consolidates PySpark processing and BigQuery output generation.

**`tests/`** — Contains tests covering ingestion, workflow behavior, and Spark-related validation.

## 9. Design Decisions and Limitations

Several choices were made to prioritize reproducibility and manageable operational costs.

**Batch processing instead of continuously running analytics**

The included workflow processes a defined synthetic dataset through a manually invoked Spark batch. It is not a continuously operating, low-latency detection system.

**Deterministic detection logic**

Identity-risk findings are computed through explicit PySpark logic rather than generated by a language model. This makes the detection rules inspectable and testable.

**Synthetic data**

The included datasets support development and demonstration without requiring access to confidential enterprise identity records. They do not represent the full variability of production IAM environments.

**Replaceable analytical outputs**

BigQuery result tables reflect the current batch's findings. The workflow is not designed as a historical append-only detection warehouse.

**Cost-conscious operation**

Compute-intensive processing runs only when invoked, with bounded Spark resources and execution time.

These decisions suit an independent engineering demonstration. Production adoption would require additional work on scalability, operational monitoring, access controls, data quality, and detection validation.

## 10. Relationship to IAM Insights

This repository is one component of the broader IAM Insights architecture.

| Repository | Responsibility |
|---|---|
| **IAM_NEW_1** | IAM event ingestion, Parquet storage, PySpark transformations, and BigQuery identity analytics |
| **multi-agent-iam-demo** | Governed agentic investigation, semantic catalog, MCP tools, query validation, application workflows, and evaluation |

The broader project explores how structured identity analytics can support evidence-backed investigations through an AI-assisted interface.

The pipeline and agent repositories are documented separately to make their individual responsibilities and implementation boundaries clear.

**Project portfolio:** https://sasidharmeka.github.io/iam-insights/

**Agent and evaluation repository:** https://github.com/sasidharmeka/multi-agent-iam-demo

---

*This repository is an independent technical project using synthetic IAM data. It is intended for engineering demonstration and experimentation, not as a validated production security detection system.*
