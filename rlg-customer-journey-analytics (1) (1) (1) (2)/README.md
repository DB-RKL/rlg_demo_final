# Royal London GA4 Analytics Demo

Interactive Databricks App demonstrating GA4 web analytics, ISA journey funnel tracking, and ML-powered customer churn prediction for Royal London Group.

## Prerequisites

- Databricks workspace with **Unity Catalog** and **Lakebase** enabled
- A running **SQL Warehouse** (Serverless recommended)
- **Databricks CLI** v0.200+ installed and authenticated (`databricks auth login`)
- `python3` available on your PATH

## Quick Start

```bash
git clone <repo-url>
cd rlg
./setup.sh
```

The script will:
1. Prompt you for your **catalog name** and **SQL warehouse ID**
2. Create a Lakebase Postgres instance (~2-5 min)
3. Deploy the app and notebooks via Databricks Asset Bundles
4. Run the full data pipeline (~10 min)
5. Print the live app URL

## What Gets Created

| Resource | Description |
|----------|-------------|
| Unity Catalog schema | `<catalog>.ga4_analytics` with 6 Delta tables |
| Synthetic data | 300K+ GA4 events, 2000 users, 60 days, call center transcripts |
| ML model | Gradient Boosting churn predictor registered in UC via MLflow |
| Lakebase instance | Postgres database with 4 tables for low-latency serving |
| Databricks App | FastAPI dashboard with ISA funnel, churn alerts, member detail |

## Architecture

```
setup.sh
  |
  |-- Creates Lakebase instance
  |-- Patches config with your values
  |-- databricks bundle deploy
  |       |-- Deploys App (FastAPI + embedded UI)
  |       |-- Creates Job: rlg_setup_pipeline
  |
  |-- databricks bundle run rlg_setup_pipeline
          |-- 00_setup         (schema + table DDL + SP grants)
          |-- 01_generate      (synthetic GA4 events + call transcripts)
          |-- 02_isa_analytics  (sessionization + ISA funnel)
          |-- 03_behavioral    (churn features + alerts)
          |-- 04_churn_model   (ML training + scoring)
          |-- 06_sync_lakebase (Postgres DB/tables + data sync)
```

## Project Structure

```
rlg/
├── setup.sh                  # One-command setup script
├── databricks.yml            # Databricks Asset Bundle config
├── README.md
├── app/
│   ├── app.yaml              # App deployment config
│   ├── requirements.txt
│   └── backend/
│       └── main.py           # FastAPI backend
└── notebooks/
    ├── 00_setup.py           # Schema + table creation + grants
    ├── 01_generate_synthetic_data.py
    ├── 02_isa_journey_analytics.py
    ├── 03_behavioral_analytics.py
    ├── 04_churn_model.py
    ├── 05_churn_scoring.py   # Optional: scheduled re-scoring
    └── 06_sync_to_lakebase.py
```

## Workshop Guide

Follow these steps during a hands-on session. Total time: **~20 minutes** (mostly waiting for Lakebase and pipeline).

### Step 1 -- Prerequisites check (~2 min)

Confirm participants have:

- Databricks CLI installed: `databricks --version` (needs v0.200+)
- CLI authenticated: `databricks current-user me` should return their username
- A running SQL Warehouse ID (find it in **SQL Warehouses** in the workspace sidebar)

### Step 2 -- Clone and run setup (~5 min hands-on, ~5 min wait)

```bash
git clone <repo-url>
cd rlg
chmod +x setup.sh
./setup.sh
```

The script prompts for four values:

| Prompt | Default | Notes |
|--------|---------|-------|
| Catalog name | `rlg_demo_catalog` | Will be created if it doesn't exist |
| SQL Warehouse ID | *(required)* | Copy from the warehouse URL or details page |
| Lakebase instance name | `rlg-lakebase` | Any unique name in the workspace |
| App name | `rlg-demo` | Must be unique across the workspace |

After confirming, the script creates the Lakebase instance (2-5 min wait), patches config files, deploys the bundle, and submits the pipeline job.

### Step 3 -- Watch the pipeline (~10 min)

Open the **Workflows** page in the workspace and find the **RLG Demo - Full Setup** job. The six tasks run in sequence:

1. `setup_schema` -- creates catalog, schema, and Delta tables (~1 min)
2. `generate_data` -- 300K+ synthetic GA4 events, users, call transcripts (~3 min)
3. `isa_analytics` -- sessionisation, ISA funnel, transition analysis (~2 min)
4. `behavioral` -- churn features, call sentiment, risk scoring (~2 min)
5. `churn_model` -- ML training with MLflow, UC model registry (~2 min)
6. `sync_to_lakebase` -- Delta to Postgres sync for low-latency app reads (~1 min)

> **Note**: `05_churn_scoring.py` is included as an optional notebook for scheduled re-scoring. It is not part of the main pipeline and can be attached to a separate job if needed.

### Step 4 -- Explore the app

Once the pipeline completes, open the app URL printed at the end of `setup.sh` (or find it under **Apps** in the workspace). The app has three tabs:

- **ISA Journey Analytics** -- Sankey funnel with forward flows, drop-offs, and back-step ribbons
- **Churn Prevention** -- At-risk members ranked by ML churn score with drill-down
- **Contact Centre Alerts** -- Proactive retention alerts with recommended actions

Click any funnel stage bar to see session-level detail. Use the AI Assistant (sparkle button, bottom-right) to ask natural-language questions about the data.

## Customisation

### Bringing your own GA4 data

The synthetic data generator (`01_generate_synthetic_data.py`) follows the [GA4 BigQuery Export Schema](https://support.google.com/analytics/answer/7029846). To use real data:

1. Export GA4 data from BigQuery to a Delta table (or use the BigQuery federation connector)
2. Skip notebook `01` and point notebook `02` at your raw events table by editing the SQL in the `ga4_events_flat` view
3. Re-run the pipeline: `databricks bundle run rlg_setup_pipeline`

### Changing funnel stages

The ISA funnel stages are defined in three places:

- `01_generate_synthetic_data.py` -- the `ISA_FUNNEL_STAGES` list
- `02_isa_journey_analytics.py` -- the `stage_order` CTE and the `ga4_isa_funnel` boolean columns
- `app/backend/main.py` -- the `/api/isa/funnel` SQL query

Update all three consistently to change the funnel shape.

### Disabling Lakebase

If Lakebase is unavailable, set `USE_LAKEBASE` to `"false"` in `app/app.yaml` before running `setup.sh`. The app will fall back to querying the SQL Warehouse directly (slightly higher latency).

## Troubleshooting

| Issue | Cause | Fix |
|-------|-------|-----|
| App returns 500 on all APIs | Warehouse ID not set | Ensure `DATABRICKS_WAREHOUSE_ID` is in `app.yaml` env (setup.sh handles this automatically) |
| `sync_to_lakebase` task fails with auth error | Serverless jobs use ephemeral tokens that Lakebase may reject | Re-run the task; the app falls back to the SQL Warehouse so the dashboard still works |
| Pipeline fails on `generate_data` with `faker` import error | Cluster doesn't have the `faker` package | The notebook installs it via `%pip install faker`; ensure the cluster allows pip installs |
| App shows "Setup Required" | Pipeline hasn't finished yet | Wait for all 6 tasks to complete in the Jobs UI |
| `databricks bundle deploy` fails with permission error | User lacks workspace-level CREATE permissions | Ask the workspace admin to grant `CAN_MANAGE` on the target folder |
| Lakebase instance stuck in CREATING state | Provisioning can take up to 10 minutes in some regions | Wait, or delete and recreate: `databricks database delete-database-instance <name>` |

## Refreshing Data

Re-run the pipeline anytime to regenerate data:

```bash
databricks bundle run rlg_setup_pipeline
```

## Teardown

```bash
databricks bundle destroy
databricks database delete-database-instance <instance-name>
```
