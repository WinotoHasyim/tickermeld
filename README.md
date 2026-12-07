# TickerMeld

TickerMeld is a batch ELT platform that combines US equity market data with company filings and financial facts. It is built to answer historical questions such as _“what market activity and company context surrounded yesterday's price or volume move?”_ for a fixed universe of AAPL, MSFT, NVDA, AMZN, and META.

## Table of contents

- [Project goal](#project-goal)
- [Architecture](#architecture)
- [Data sources](#data-sources)
- [Technology stack](#technology-stack)
- [Data layout](#data-layout)
- [Repository structure](#repository-structure)
- [Run locally](#run-locally)
- [Run a pipeline manually](#run-a-pipeline-manually)

## Project goal

Market data alone can show that something happened, but it does not explain the surrounding company context. TickerMeld brings trades, quotes, bars, news, corporate actions, SEC submissions, and XBRL Company Facts into one warehouse so they can eventually be modeled together with dbt.

This project intentionally uses scheduled batch processing. It supports daily historical analysis and reproducible backfills.

## Architecture

![TickerMeld data platform architecture](assets/architecture.png)

Kestra starts isolated ingestion containers for finite jobs. dlt extracts and normalizes each response, writes Parquet load files to GCS, and loads native tables in the BigQuery `raw` dataset. The daily parent flow waits for its ingestion subflows before starting `dbt build`.

## Data sources

| Provider | Dataset | Raw grain or shape |
| --- | --- | --- |
| Alpaca | Assets | One asset snapshot per configured symbol and ingestion date |
| Alpaca | Daily bars | One OHLCV bar per symbol and market date |
| Alpaca | Minute bars | One OHLCV bar per symbol and minute |
| Alpaca | Trades | One reported trade per symbol and event timestamp |
| Alpaca | Quotes | One quote update per symbol and event timestamp |
| Alpaca | News | One article with a normalized child table for its symbols |
| Alpaca | Corporate actions | One table per returned action subtype, such as cash dividends |
| SEC EDGAR | Submissions | One filing per CIK and accession number, plus entity metadata |
| SEC EDGAR | Company Facts | One XBRL observation per CIK, taxonomy, concept, unit, and reporting context |

## Technology stack

| Area | Technology | Purpose |
| --- | --- | --- |
| Extraction and loading | Python, dlt | API extraction, normalization, schema evolution, and BigQuery loads |
| Object storage | Google Cloud Storage | Retained Parquet staging files |
| Warehouse | BigQuery | Native Bronze, Silver, and Gold datasets |
| Transformation | dbt | Source contracts, tests, and analytical modeling |
| Orchestration | Kestra | Schedules, reusable subflows, backfills, and task ordering |
| Infrastructure | Terraform | GCS bucket, BigQuery datasets, and required Google APIs |
| Runtime | Docker Compose | Separate Kestra, ingestion, and dbt images for local development |
| Dependency management | uv | Locked Python and development dependencies |

## Data layout

Terraform provisions three BigQuery datasets:

| Dataset | Layer | Responsibility |
| --- | --- | --- |
| `raw` | Bronze | Native, source-shaped tables loaded by dlt, including dlt lineage metadata |
| `staging` | Silver | Cleaned, renamed, typed, and tested dbt models |
| `analytics` | Gold | Business-facing facts, dimensions, and later analytical outputs |

## Repository structure

```text
tickermeld/
├── pipelines/                 # Alpaca and SEC dlt pipelines
│   ├── helpers/               # Shared time, SEC, partition, and dlt helpers
│   └── Dockerfile             # Ingestion runtime image
├── orchestration/
│   ├── flows/                 # Reusable ingestion, backfill, and analytics flows
│   ├── application.yml        # Local Kestra configuration
│   └── Dockerfile             # Kestra image with pinned plugins
├── dbt/
│   ├── models/sources.yml     # Explicit raw-source contracts
│   ├── dbt_project.yml
│   ├── profiles.yml
│   └── Dockerfile             # Transformation runtime image
├── infrastructure/            # Terraform configuration for GCP
├── docker-compose.yml         # Local Kestra, Postgres, and image builds
├── pyproject.toml
└── uv.lock
```

## Run locally

### Prerequisites

- A Google Cloud project with billing enabled
- Google Cloud CLI, Terraform, Docker with Compose, and Git
- Alpaca API credentials
- Python 3.13 and uv for running pipelines outside Docker

### 1. Clone and configure

```bash
git clone https://github.com/WinotoHasyim/tickermeld.git
cd tickermeld

cp .env.example .env
cp infrastructure/terraform.tfvars.example infrastructure/terraform.tfvars
```

Fill in the project, bucket, API, SEC user-agent, Postgres, and local Kestra credentials. Then create local Application Default Credentials:

```bash
gcloud auth application-default login
```

Kestra Open Source reads `secret()` values from base64-encoded environment variables. Create an ignored `.env_encoded` file with these keys:

```dotenv
SECRET_APCA_API_KEY_ID=<base64-encoded Alpaca key ID>
SECRET_APCA_API_SECRET_KEY=<base64-encoded Alpaca secret key>
SECRET_SEC_USER_AGENT=<base64-encoded SEC user agent>
```

Encode an individual value with:

```bash
printf %s 'value-to-encode' | base64 -w0
```

### 2. Provision GCP resources

```bash
terraform -chdir=infrastructure init
terraform -chdir=infrastructure plan -out=tfplan
terraform -chdir=infrastructure apply tfplan
```

This enables the required APIs and creates the private GCS bucket plus the `raw`, `staging`, and `analytics` BigQuery datasets. Terraform manages infrastructure only. dlt creates and evolves the source tables during successful loads.

### 3. Build and start the local stack

```bash
docker compose --profile build build ingestion-image dbt-image
docker compose build kestra
docker compose up kestra-postgres kestra
```

Open Kestra at [http://localhost:8080](http://localhost:8080) and sign in with the admin credentials from `.env`. The local file watcher loads the YAML definitions from `orchestration/flows/`.

## Run a pipeline manually

Install the locked dependencies:

```bash
uv sync
```

The runners read credentials and destinations from `.env`. Examples:

```bash
# Current asset snapshot
uv run python -m pipelines.assets

# Half-open UTC interval: [start, end)
uv run python -m pipelines.trades \
  2026-11-28T14:00:00+00:00 \
  2026-11-28T15:00:00+00:00

# Historical SEC submission backfill
uv run python -m pipelines.sec_submissions \
  backfill 2025-01-01 2026-01-01

# One filing-date interval of SEC Company Facts
uv run python -m pipelines.sec_company_facts \
  2026-11-27 2026-11-28
```

Run dbt independently with:

```bash
uv run --group dbt dbt build --project-dir dbt --profiles-dir dbt
```
