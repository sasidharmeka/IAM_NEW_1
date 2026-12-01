
# IAM Insights — GCP Identity Analytics Pipeline

**An end-to-end data engineering pipeline for identity and access management (IAM) security analytics, built using Google Cloud Pub/Sub, Cloud Storage, Dataproc Serverless (PySpark), BigQuery, and GitHub Actions.**

[View the IAM Insights project portfolio](https://sasidharmeka.github.io/iam-insights/) · [Explore the companion AI agent repository](https://github.com/sasidharmeka/multi-agent-iam-demo)

## 1. Project Overview

Enterprise identity systems generate information across authentication platforms, directories, access-governance tools, HR lifecycle systems, and business applications. Investigating identity risks requires consolidating these sources into a consistent analytical view.

This repository implements the **data ingestion, transformation, and identity-risk analytics layer** of IAM Insights. It processes **five synthetic operational data sources and one synthetic reference feed**, writes source-organized Parquet data to Cloud Storage, and produces **22 BigQuery analytics outputs** using a consolidated Dataproc Serverless PySpark batch.

The pipeline is designed for inspectable detection logic, reproducible runs, and cost-conscious experimentation. It uses synthetic input data rather than confidential enterprise records. It does **not** continuously monitor production IAM environments or claim independently validated detection accuracy.

## 2. Data Pipeline Architecture

![IAM Insights synthetic IAM data engineering pipeline: five operational sources and one reference feed flow through Pub/Sub, Cloud Storage, Dataproc Serverless PySpark, and BigQuery](assets/iam-synthetic-pipeline.png)

*Figure: Five synthetic operational sources (Okta, Saviynt, Active Directory, HR Lifecycle, and Application Usage), plus an Anomaly Key reference feed, are processed into 22 BigQuery analytics outputs. Individual dataset record counts are intentionally omitted from the diagram.*

### Input Sources

| Type | Synthetic Input | Role |
| --- | --- | --- |
| Operational | Okta | Authentication and login events |
| Operational | Saviynt | Access requests and approval information |
| Operational | Active Directory | Group membership and access-change events |
| Operational | HR Lifecycle | Identity lifecycle and job-role context |
| Operational | Application Usage | Application activity and usage signals |
| Reference | Anomaly Key | Reference annotations used in analytics |

### Processing Flow

1. **Event producer → Pub/Sub.** `producer.py` validates the six included CSV datasets and publishes their records to an environment-scoped Pub/Sub topic.
2. **Consumer → Cloud Storage.** `consumer.py` groups and deduplicates received records, writes Parquet files under source-specific Cloud Storage paths, and acknowledges messages only after successful uploads.
3. **Dataproc Serverless → PySpark.** A consolidated, manually triggered Spark batch reads the source files using explicit schemas and runs the identity-risk analytics logic.
4. **BigQuery outputs.** The batch replaces the current result tables, recording detection and run metadata for review.
5. **Downstream investigation.** The separate IAM Insights agent application can use the resulting analytics as evidence for investigations; that application is not implemented in this repository.

## 3. Identity-Security Analytics

The PySpark processing layer produces **22 BigQuery result tables**, covering categories such as authentication anomalies, privilege governance, identity lifecycle, application activity, and consolidated risk findings.

| Category | Example Outputs |
| --- | --- |
| Authentication security | MFA bypass, impossible travel, impossible-login anomalies |
| Privilege and entitlement governance | Privilege escalation without a request, role drift, stale access |
| Identity lifecycle | Orphaned users and events, identity timelines |
| Access and activity anomalies | Shadow access, rejected-but-executed changes, suspicious approval behavior |
| Behavioral and consolidated analytics | Unusual activity sequences, excessive data transfer, risk scores |

<details>
<summary>View all 22 result tables</summary>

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

</details>

Outputs include metadata such as detection name, deterministic finding ID, event date, pipeline run ID, and detection timestamp. The risk scores are **rule-based**, not calibrated probabilities.

## 4. Running the Pipeline

The workflow is manually launched from **Actions → IAM Pipeline (Manual, Low Cost) → Run workflow**.

There are three supported modes:

| Mode | What Happens | Google Cloud Use |
| --- | --- | --- |
| `validate-only` | Python compilation, linting, and tests | None; no GCP authentication |
| `ingestion-only` | Pub/Sub publishing, consumption, and Parquet uploads | Ingestion and storage only |
| `full-pipeline` | Ingestion, one Dataproc Serverless Spark batch, and BigQuery writes | Includes serverless compute |

**Recommended order:** Run `validate-only`, then `ingestion-only`, and finally `full-pipeline` once the earlier stages succeed.

No cloud pipeline runs automatically on commits, pull requests, or a schedule. Execution is intentional to help control costs.

## 5. Google Cloud and GitHub Configuration

Create a GitHub Environment, such as `dev`, and configure the following variables:

| Variable | Purpose |
| --- | --- |
| `GCP_PROJECT_ID` | Google Cloud project ID |
| `BUCKET_NAME` | Cloud Storage bucket name (without `gs://`) |
| `BQ_DATASET` | Destination BigQuery dataset (full pipeline) |
| `DATAPROC_SERVICE_ACCOUNT` | Service account for the Spark batch (full pipeline) |
| `GCP_REGION` | Region; defaults to `us-central1` |

The workflow supports either **Workload Identity Federation** (`WIF_PROVIDER` and `DEPLOY_SERVICE_ACCOUNT`) or a **GitHub Environment secret** containing a service account key (`GCP_SA_KEY`).

Avoid committing credentials to the repository. For production or shared deployments, separate identities and reduce permissions to the least required.

Keep Cloud Storage, Dataproc Serverless, and BigQuery in compatible locations.

See [the GitHub Actions workflow](.github/workflows/run-pipeline.yaml) for execution details.

## 6. Cost-Conscious Design

This pipeline deliberately avoids continuously running orchestration services.

Safeguards include:

- Manual GitHub Actions execution; no schedule or automatic cloud deployment.
- A validation mode that does not authenticate to Google Cloud.
- One Dataproc Serverless Spark batch per full run.
- A maximum of two Spark executors for this sample workload.
- A **30-minute Dataproc batch TTL** and **45-minute GitHub wait limit**.
- A **30-day object-deletion lifecycle** for newly created dedicated buckets.
- A one-day retention period for unacknowledged Pub/Sub messages.

The repository does not depend on Cloud Composer, Airflow, Cloud Run, Cloud Scheduler, Workflows, Docker images, or always-on virtual machines.

**Cost limitation:** Runtime caps are not monetary spending limits. Google Cloud billing can still be affected by pricing, retries, retained resources, and unrelated usage. Configure a Google Cloud budget and alerts before running the full pipeline.

## 7. Local Development and Validation

For macOS, install the development dependencies and run the tests:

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

For a local Spark dry run using previously prepared Parquet files:

```bash
spark-submit spark_job/spark_transformation_job.py \
  --env=dev \
  --input_root=file:///absolute/path/to/source \
  --bq_project=local-project \
  --bq_dataset=iam_data_dev \
  --run_id=local-001 \
  --dry_run
```

The GitHub Actions workflow is the documented path for the end-to-end cloud run because it handles resource setup, authentication, ingestion, and Spark submission.

## 8. Repository Structure

```text
IAM_NEW_1/
├── .github/workflows/run-pipeline.yaml  # Manual workflow
├── config/gcs-lifecycle.json           # New-bucket lifecycle configuration
├── data/                               # Six synthetic CSV inputs
├── producer.py                         # Validates and publishes IAM records
├── consumer.py                         # Deduplicates and stores Parquet
├── ingest.py                           # Bounded producer/consumer entry point
├── pipeline_config.py                  # Source definitions and required columns
├── spark_job/
│   ├── schemas.py                      # Explicit Spark source schemas
│   ├── detections.py                   # Identity-risk analytics logic
│   └── spark_transformation_job.py     # Consolidated Spark/BigQuery batch
├── tests/                              # Pipeline and Spark validation
└── README.md
```

## 9. Design Choices and Limitations

- **Synthetic source data:** This is a technical demonstration and cannot establish enterprise detection accuracy or represent every real-world IAM edge case.
- **Manual batch processing:** The pipeline is not an always-on or low-latency alerting system.
- **Deterministic analytics:** Detection logic is implemented in inspectable PySpark functions, not generated by an LLM.
- **Replaceable outputs:** A full run overwrites current BigQuery result tables instead of maintaining an append-only historical warehouse.
- **Cost versus scale:** Small, bounded serverless batches are appropriate for the demonstration; production-scale reliability and performance have not been established.

These boundaries are intentional: the project demonstrates the engineering architecture and evaluation opportunities without presenting synthetic results as production security outcomes.

## 10. Relationship to IAM Insights

| Resource | Responsibility |
| --- | --- |
| **This repository — [IAM_NEW_1](https://github.com/sasidharmeka/IAM_NEW_1)** | Synthetic IAM ingestion, deduplicated Parquet storage, PySpark transformations, and 22 BigQuery outputs |
| **[multi-agent-iam-demo](https://github.com/sasidharmeka/multi-agent-iam-demo)** | Governed agent investigation, MCP tools, semantic catalog, deterministic query validation, interface, and evaluation |
| **[IAM Insights Portfolio](https://sasidharmeka.github.io/iam-insights/)** | Architecture walkthrough, demonstration, evidence, limitations, and proposed extensions |

---

*Independent technical project using synthetic IAM data. Not intended or validated for production security decision-making.*
