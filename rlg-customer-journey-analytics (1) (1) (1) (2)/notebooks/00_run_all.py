# Databricks notebook source
# MAGIC %md
# MAGIC # Royal London GA4 Demo - One-Click Setup
# MAGIC
# MAGIC **Run this notebook to deploy the entire demo.** Fill in the widgets above and click **Run All**.
# MAGIC
# MAGIC What it does:
# MAGIC 1. Creates Unity Catalog schema and Delta tables
# MAGIC 2. Generates 300K+ synthetic GA4 events
# MAGIC 3. Builds ISA funnel analytics and transition analysis
# MAGIC 4. Trains a churn prediction ML model with MLflow
# MAGIC 5. Creates a Lakebase Postgres instance and syncs data
# MAGIC 6. Creates an AI/BI Genie space, deploys the App with Genie integration
# MAGIC
# MAGIC **Time: ~15 minutes total**

# COMMAND ----------

# DBTITLE 1,Install psycopg2 for Lakebase sync
# MAGIC %pip install --upgrade databricks-sdk psycopg2-binary -q

# COMMAND ----------

dbutils.widgets.text("catalog", "rlg_demo_catalog", "1. Catalog Name")
dbutils.widgets.text("warehouse_id", "", "2. SQL Warehouse ID (required)")
dbutils.widgets.text("lakebase_name", "rlg-lakebase", "3. Lakebase Instance Name")
dbutils.widgets.text("app_name", "rlg-demo", "4. App Name")

CATALOG = dbutils.widgets.get("catalog")
WAREHOUSE_ID = dbutils.widgets.get("warehouse_id")
LAKEBASE_NAME = dbutils.widgets.get("lakebase_name")
APP_NAME = dbutils.widgets.get("app_name")
SCHEMA = "ga4_analytics"
PG_DB = "royal_london_app"

assert WAREHOUSE_ID.strip(), "SQL Warehouse ID is required. Find it in SQL Warehouses > your warehouse > Connection details."

print(f"Catalog:           {CATALOG}")
print(f"Schema:            {SCHEMA}")
print(f"Warehouse ID:      {WAREHOUSE_ID}")
print(f"Lakebase instance: {LAKEBASE_NAME}")
print(f"App name:          {APP_NAME}")

# COMMAND ----------

# MAGIC %run ./00_setup $catalog=$catalog $schema=ga4_analytics $app_name=$app_name

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1/6: Schema + Tables

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2/6: Generate Synthetic Data (~3 min)

# COMMAND ----------

# MAGIC %run ./01_generate_synthetic_data $catalog=$catalog $schema=ga4_analytics

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3/6: ISA Journey Analytics (~2 min)

# COMMAND ----------

# MAGIC %run ./02_isa_journey_analytics $catalog=$catalog $schema=ga4_analytics

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4/6: Behavioral Analytics + Churn Features (~2 min)

# COMMAND ----------

# MAGIC %run ./03_behavioral_analytics $catalog=$catalog $schema=ga4_analytics

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5/6: Churn Prediction Model (~2 min)

# COMMAND ----------

# MAGIC %run ./04_churn_model $catalog=$catalog $schema=ga4_analytics

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6/6: Lakebase + Genie Space + Deploy App

# COMMAND ----------

from databricks.sdk import WorkspaceClient
import time, json

w = WorkspaceClient()
current_user = w.current_user.me().user_name

print(f"Running as: {current_user}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Lakebase Autoscaling project

# COMMAND ----------

import json
import psycopg2
from databricks.sdk.service.postgres import Project, ProjectSpec

LAKEBASE_NAME = dbutils.widgets.get("lakebase_name")
PG_DB = "royal_london_app"
PROJECT_PATH = f"projects/{LAKEBASE_NAME}"
BRANCH_PATH = f"{PROJECT_PATH}/branches/production"
ENDPOINT_PATH = f"{BRANCH_PATH}/endpoints/primary"

# --- Create Autoscaling project if it doesn't exist ---
try:
    project = w.postgres.get_project(PROJECT_PATH)
    print(f"Lakebase project '{LAKEBASE_NAME}' already exists")
except Exception:
    print(f"Creating Lakebase Autoscaling project '{LAKEBASE_NAME}'...")
    w.postgres.create_project(
        project=Project(spec=ProjectSpec(display_name=LAKEBASE_NAME, pg_version=17)),
        project_id=LAKEBASE_NAME,
    ).wait()
    print(f"Project '{LAKEBASE_NAME}' created and ready.")

# --- Get endpoint host ---
print("Getting endpoint info...")
for attempt in range(40):
    try:
        ep = w.postgres.get_endpoint(ENDPOINT_PATH)
        if ep.status and ep.status.hosts and ep.status.hosts.host:
            LAKEBASE_HOST = ep.status.hosts.host
            break
    except Exception:
        pass
    time.sleep(15)
    print(".", end="", flush=True)
else:
    raise RuntimeError(f"Endpoint not ready after 10 min: {ENDPOINT_PATH}")

print(f"\nLakebase host: {LAKEBASE_HOST}")

# --- Find or create the app database via the Autoscaling API ---
LAKEBASE_DB_PATH = None
for db in w.postgres.list_databases(parent=BRANCH_PATH):
    db_info = w.postgres.get_database(db.name)
    if db_info.status and db_info.status.postgres_database == PG_DB:
        LAKEBASE_DB_PATH = db.name
        print(f"Database '{PG_DB}' found: {LAKEBASE_DB_PATH}")
        break

if not LAKEBASE_DB_PATH:
    # Create via SQL first, then it appears as a registered resource
    email = spark.sql("SELECT current_user()").first()[0]
    cred = w.postgres.generate_database_credential(endpoint=ENDPOINT_PATH)
    conn = psycopg2.connect(
        host=LAKEBASE_HOST, port=5432, dbname="databricks_postgres",
        user=email, password=cred.token, sslmode="require", connect_timeout=10,
    )
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute(f"SELECT 1 FROM pg_database WHERE datname = '{PG_DB}'")
    if not cur.fetchone():
        cur.execute(f'CREATE DATABASE "{PG_DB}"')
        print(f"Created database '{PG_DB}'")
    cur.close()
    conn.close()
    # Wait for it to appear in the branch metadata
    for i in range(20):
        for db in w.postgres.list_databases(parent=BRANCH_PATH):
            db_info = w.postgres.get_database(db.name)
            if db_info.status and db_info.status.postgres_database == PG_DB:
                LAKEBASE_DB_PATH = db.name
                break
        if LAKEBASE_DB_PATH:
            break
        time.sleep(5)
    print(f"Database '{PG_DB}' registered: {LAKEBASE_DB_PATH}")

assert LAKEBASE_DB_PATH, f"Could not find database resource path for '{PG_DB}'"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Sync Delta tables to Lakebase

# COMMAND ----------

dbutils.widgets.text("lakebase_instance", LAKEBASE_NAME, "Lakebase Instance")

# COMMAND ----------

# MAGIC %run ./06_sync_to_lakebase $catalog=$catalog $schema=ga4_analytics $lakebase_instance=$lakebase_name

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create AI/BI Genie Space

# COMMAND ----------

dbutils.widgets.get("warehouse_id")

# COMMAND ----------

# MAGIC %run ./07_create_genie_space $catalog=$catalog $schema=ga4_analytics $warehouse_id=$warehouse_id

# COMMAND ----------

# MAGIC %md
# MAGIC ### Deploy the App

# COMMAND ----------

import os
from databricks.sdk.service.workspace import ImportFormat

WAREHOUSE_ID = dbutils.widgets.get("warehouse_id")
LAKEBASE_NAME = dbutils.widgets.get("lakebase_name")

# Host and DB path already set by cell 17
# LAKEBASE_HOST, LAKEBASE_DB_PATH, BRANCH_PATH, ENDPOINT_PATH

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
base_path = notebook_path.rsplit("/", 2)[0]
app_source_path = f"{base_path}/app"

print(f"App source path: {app_source_path}")
print(f"Lakebase DB path: {LAKEBASE_DB_PATH}")

# Patch app.yaml in the workspace with actual values
app_yaml_path = f"{app_source_path}/app.yaml"

app_yaml_content = f"""command:
  - uvicorn
  - backend.main:app
  - --host
  - 0.0.0.0
  - --port
  - "8000"
env:
  - name: DATABRICKS_CATALOG
    value: {CATALOG}
  - name: DATABRICKS_SCHEMA
    value: {SCHEMA}
  - name: LAKEBASE_HOST
    value: {LAKEBASE_HOST}
  - name: LAKEBASE_DB
    value: {PG_DB}
  - name: USE_LAKEBASE
    value: "true"
  - name: LAKEBASE_INSTANCE
    value: {LAKEBASE_NAME}
  - name: DATABRICKS_WAREHOUSE_ID
    value: {WAREHOUSE_ID}
  - name: GENIE_SPACE_ID
    value: {GENIE_SPACE_ID}
resources:
  - name: sql-warehouse
    type: sql_warehouse
    sql_warehouse:
      id: {WAREHOUSE_ID}
      permission: CAN_USE
  - name: genie-space
    type: genie_space
    genie_space:
      id: {GENIE_SPACE_ID}
      permission: CAN_RUN
  - name: lakebase-db
    type: postgres
    postgres:
      branch: {BRANCH_PATH}
      database: {LAKEBASE_DB_PATH}
      permission: CAN_CONNECT_AND_CREATE
"""

w.workspace.import_(
    path=f"/Workspace{app_yaml_path}" if not app_yaml_path.startswith("/Workspace") else app_yaml_path,
    content=__import__("base64").b64encode(app_yaml_content.encode()).decode(),
    format=ImportFormat.RAW,
    overwrite=True
)

print(f"Patched app.yaml with: catalog={CATALOG}, warehouse={WAREHOUSE_ID}, lakebase={LAKEBASE_HOST}, genie_space={GENIE_SPACE_ID}")

# COMMAND ----------

APP_NAME = dbutils.widgets.get("app_name")

from databricks.sdk.service.apps import App, AppDeployment

try:
    existing = w.apps.get(APP_NAME)
    app_exists = True
except Exception:
    app_exists = False

if app_exists:
    print(f"App '{APP_NAME}' already exists (state: {existing.app_status.state}), redeploying...")
    if existing.app_status.state.value != "RUNNING":
        try:
            print(f"Starting app '{APP_NAME}'...")
            w.apps.start(APP_NAME).result()
            print("App is now running.")
        except Exception as e:
            if "ACTIVE" in str(e) or "RUNNING" in str(e):
                print(f"App compute already active, proceeding to deploy...")
            else:
                raise
else:
    print(f"Creating app '{APP_NAME}'...")
    w.apps.create(App(name=APP_NAME, description="Royal London GA4 Analytics Demo")).result()

workspace_app_path = f"/Workspace{app_source_path}" if not app_source_path.startswith("/Workspace") else app_source_path

for attempt in range(6):
    try:
        deployment = w.apps.deploy(APP_NAME, AppDeployment(source_code_path=workspace_app_path))
        print(f"Deployment ID: {deployment.deployment_id}")
        try:
            print(f"Status: {deployment.status.state}")
        except (KeyError, AttributeError):
            print("Status: PENDING")
        break
    except Exception as e:
        if "deployment in progress" in str(e).lower() and attempt < 5:
            print(f"Existing deployment in progress, waiting 30s... (attempt {attempt+1}/6)")
            time.sleep(30)
        else:
            raise

# COMMAND ----------

# DBTITLE 1,Grant App Service Principal Access
# Grant the app's service principal all required access:
#   1. Unity Catalog: USE CATALOG, USE SCHEMA, SELECT
#   2. App resources: SQL warehouse, Genie space, Lakebase (Autoscaling)
#   3. Lakebase Postgres: OAuth role + full CRUD on all tables
#   4. Genie space: explicit CAN_RUN permission
# This makes the project fully portable - no manual permission setup needed.
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.apps import (
    App, AppResource,
    AppResourceSqlWarehouse, AppResourceSqlWarehouseSqlWarehousePermission,
    AppResourceGenieSpace, AppResourceGenieSpaceGenieSpacePermission,
    AppResourcePostgres, AppResourcePostgresPostgresPermission,
)
import psycopg2

w = WorkspaceClient()
APP_NAME = dbutils.widgets.get("app_name")
CATALOG = dbutils.widgets.get("catalog")
WAREHOUSE_ID = dbutils.widgets.get("warehouse_id")
LAKEBASE_NAME = dbutils.widgets.get("lakebase_name")
SCHEMA = "ga4_analytics"
PG_DB = "royal_london_app"
# BRANCH_PATH, LAKEBASE_DB_PATH, ENDPOINT_PATH set by cell 17

# --- Get app service principal ---
app_info = w.apps.get(APP_NAME)
sp_numeric_id = app_info.service_principal_id
sp = w.service_principals.get(sp_numeric_id)
sp_app_id = sp.application_id
print(f"App service principal: {sp.display_name} ({sp_app_id})")

# --- 1. Unity Catalog grants ---
spark.sql(f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `{sp_app_id}`")
spark.sql(f"GRANT USE SCHEMA ON SCHEMA {CATALOG}.{SCHEMA} TO `{sp_app_id}`")
spark.sql(f"GRANT SELECT ON SCHEMA {CATALOG}.{SCHEMA} TO `{sp_app_id}`")
print(f"Granted USE CATALOG, USE SCHEMA, SELECT on {CATALOG}.{SCHEMA}")

# --- 2. Attach all app resources (SQL warehouse, Genie space, Lakebase) ---
resources = [
    AppResource(
        name="sql-warehouse",
        sql_warehouse=AppResourceSqlWarehouse(
            id=WAREHOUSE_ID,
            permission=AppResourceSqlWarehouseSqlWarehousePermission.CAN_USE,
        ),
    ),
    AppResource(
        name="genie-space",
        genie_space=AppResourceGenieSpace(
            name="Royal London GA4 Analytics",
            space_id=GENIE_SPACE_ID,
            permission=AppResourceGenieSpaceGenieSpacePermission.CAN_RUN,
        ),
    ),
    AppResource(
        name="lakebase-db",
        postgres=AppResourcePostgres(
            branch=BRANCH_PATH,
            database=LAKEBASE_DB_PATH,
            permission=AppResourcePostgresPostgresPermission.CAN_CONNECT_AND_CREATE,
        ),
    ),
]

try:
    w.apps.update(APP_NAME, App(name=APP_NAME, resources=resources))
    print(f"Attached resources: sql-warehouse, genie-space, lakebase-db")
except Exception as e:
    print(f"Resource attachment note: {e}")
    print("Resources in app.yaml will still be applied on next deploy.")

# --- 3. Explicit Genie space permission (w.apps.update can fail silently) ---
try:
    w.api_client.do("PATCH", f"/api/2.0/permissions/genie/{GENIE_SPACE_ID}", body={
        "access_control_list": [{"service_principal_name": sp_app_id, "permission_level": "CAN_RUN"}]
    })
    print(f"Granted CAN_RUN on Genie space {GENIE_SPACE_ID} to SP")
except Exception as e:
    print(f"Genie space permission note: {e}")

# --- 4. Lakebase OAuth role + table grants ---
try:
    _ep = w.postgres.get_endpoint(ENDPOINT_PATH)
    lb_host = _ep.status.hosts.host
    email = spark.sql("SELECT current_user()").first()[0]
    cred = w.postgres.generate_database_credential(endpoint=ENDPOINT_PATH)

    # First connect to databricks_postgres to create the OAuth role
    conn_admin = psycopg2.connect(
        host=lb_host, port=5432, dbname="databricks_postgres",
        user=email, password=cred.token, sslmode="require", connect_timeout=10,
    )
    conn_admin.autocommit = True
    cur_admin = conn_admin.cursor()

    # Enable OAuth auth extension and create role (idempotent)
    cur_admin.execute("CREATE EXTENSION IF NOT EXISTS databricks_auth;")
    try:
        cur_admin.execute(f"SELECT databricks_create_role('{sp_app_id}', 'SERVICE_PRINCIPAL');")
        print(f"Created Lakebase OAuth role for SP {sp_app_id}")
    except Exception as role_err:
        if "already exists" in str(role_err).lower():
            print(f"Lakebase OAuth role for SP already exists (OK)")
        else:
            raise
    cur_admin.execute(f'GRANT CONNECT ON DATABASE {PG_DB} TO "{sp_app_id}";')
    cur_admin.close()
    conn_admin.close()

    # Now connect to the app database for schema/table grants
    conn = psycopg2.connect(
        host=lb_host, port=5432, dbname=PG_DB,
        user=email, password=cred.token, sslmode="require", connect_timeout=10,
    )
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute(f'GRANT USAGE ON SCHEMA public TO "{sp_app_id}";')
    cur.execute(f'GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO "{sp_app_id}";')
    cur.execute(f'ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO "{sp_app_id}";')
    cur.close()
    conn.close()
    print(f"Granted Lakebase CRUD on all tables in {PG_DB} to SP")
except Exception as e:
    print(f"Lakebase grant note: {e}")
    print("The app will fall back to SQL warehouse queries if Lakebase reads fail.")

print(f"\nAll permissions granted for app '{APP_NAME}'")

# COMMAND ----------

app_info = w.apps.get(APP_NAME)
app_url = getattr(app_info, "url", None) or "(deploying - check Apps UI)"
genie_url = f"https://{w.config.host}/genie/rooms/{GENIE_SPACE_ID}"

displayHTML(f"""
<div style="background:#002A5C;color:white;padding:24px;border-radius:8px;font-family:Inter,sans-serif;margin-top:16px">
  <h2 style="margin:0 0 12px 0;color:#C4A265">Setup Complete!</h2>
  <table style="color:white;font-size:14px">
    <tr><td style="padding:4px 16px 4px 0;opacity:0.7">App URL</td><td><a href="{app_url}" style="color:#C4A265" target="_blank">{app_url}</a></td></tr>
    <tr><td style="padding:4px 16px 4px 0;opacity:0.7">Genie Space</td><td><a href="{genie_url}" style="color:#C4A265" target="_blank">{genie_url}</a></td></tr>
    <tr><td style="padding:4px 16px 4px 0;opacity:0.7">Catalog</td><td>{CATALOG}.{SCHEMA}</td></tr>
    <tr><td style="padding:4px 16px 4px 0;opacity:0.7">Warehouse</td><td>{WAREHOUSE_ID}</td></tr>
    <tr><td style="padding:4px 16px 4px 0;opacity:0.7">Lakebase</td><td>{LAKEBASE_HOST}</td></tr>
  </table>
  <p style="margin:16px 0 0 0;opacity:0.7;font-size:12px">Open the App URL above once deployment completes. It may take 1-2 minutes for the app to start.</p>
</div>
""")
