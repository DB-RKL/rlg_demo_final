# Databricks notebook source
# MAGIC %md
# MAGIC # Sync Delta Tables to Lakebase
# MAGIC
# MAGIC This notebook:
# MAGIC 1. Looks up the Lakebase instance created by `setup.sh`
# MAGIC 2. Creates the `royal_london_app` database and tables (if they don't exist)
# MAGIC 3. Syncs data from Delta Lake gold tables to Lakebase for low-latency app serving

# COMMAND ----------

try:
    import psycopg2
    from databricks.sdk.service.postgres import DatabaseCredential
except (ImportError, ModuleNotFoundError):
    %pip install --upgrade databricks-sdk psycopg2-binary -q
    import psycopg2
    from databricks.sdk.service.postgres import DatabaseCredential

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Catalog")
dbutils.widgets.text("schema", "ga4_analytics", "Schema")
dbutils.widgets.text("lakebase_instance", "rlg-lakebase", "Lakebase Instance")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
LAKEBASE_INSTANCE_NAME = dbutils.widgets.get("lakebase_instance")
PG_DB = "royal_london_app"
PG_PORT = 5432

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Look Up Lakebase Instance

# COMMAND ----------

from databricks.sdk import WorkspaceClient
import time

w = WorkspaceClient()

ENDPOINT_PATH = f"projects/{LAKEBASE_INSTANCE_NAME}/branches/production/endpoints/primary"

print(f"Getting Lakebase endpoint: {ENDPOINT_PATH}")
for attempt in range(40):
    try:
        ep = w.postgres.get_endpoint(ENDPOINT_PATH)
        if ep.status and ep.status.hosts and ep.status.hosts.host:
            PG_HOST = ep.status.hosts.host
            break
    except Exception as e:
        if attempt == 0:
            print(f"Waiting for endpoint... ({e})")
    time.sleep(15)
    print(".", end="", flush=True)
else:
    raise RuntimeError(f"Endpoint not ready after 10 min")

print(f"\nLakebase endpoint ready: {PG_HOST}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Connect and Create Database + Tables

# COMMAND ----------

import psycopg2
import psycopg2.extras

email = spark.sql("SELECT current_user()").first()[0]

# Generate a proper JWT via the SDK's Postgres credential API
endpoint_name = f"projects/{LAKEBASE_INSTANCE_NAME}/branches/production/endpoints/primary"
cred = w.postgres.generate_database_credential(endpoint=endpoint_name)
pg_token = cred.token
print(f"Auth token obtained ({len(pg_token)} chars, JWT)")

def get_pg_conn(dbname="postgres"):
    return psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=dbname,
        user=email, password=pg_token, sslmode="require",
        connect_timeout=10,
    )

conn = get_pg_conn("postgres")
conn.autocommit = True
cur = conn.cursor()
cur.execute(f"SELECT 1 FROM pg_database WHERE datname = '{PG_DB}'")
if not cur.fetchone():
    cur.execute(f"CREATE DATABASE {PG_DB}")
    print(f"Created database '{PG_DB}'")
else:
    print(f"Database '{PG_DB}' already exists")
cur.close()
conn.close()

conn = get_pg_conn(PG_DB)
cur = conn.cursor()

cur.execute("""
CREATE TABLE IF NOT EXISTS isa_journey_metrics (
    metric_date VARCHAR(10),
    total_sessions BIGINT,
    isa_sessions BIGINT,
    isa_session_rate DOUBLE PRECISION,
    isa_applications_confirmed BIGINT,
    overall_conversion_rate DOUBLE PRECISION,
    avg_time_to_apply_seconds DOUBLE PRECISION,
    top_drop_off_stage VARCHAR(100)
);

CREATE TABLE IF NOT EXISTS customer_churn_features (
    user_pseudo_id VARCHAR(100),
    user_id VARCHAR(100),
    feature_date DATE,
    sessions_last_7d INT,
    sessions_last_30d INT,
    days_since_last_visit INT,
    withdrawal_pages_visited_30d INT,
    complaint_pages_visited_30d INT,
    churn_risk_score DOUBLE PRECISION,
    churn_risk_label VARCHAR(20),
    device_category_primary VARCHAR(50)
);

CREATE TABLE IF NOT EXISTS churn_alerts (
    alert_id VARCHAR(100),
    user_id VARCHAR(100),
    alert_timestamp TIMESTAMP,
    churn_risk_score DOUBLE PRECISION,
    risk_factors TEXT,
    recommended_action TEXT,
    alert_status VARCHAR(20),
    assigned_agent VARCHAR(100)
);

CREATE TABLE IF NOT EXISTS ga4_isa_funnel (
    session_id VARCHAR(200),
    user_pseudo_id VARCHAR(100),
    session_date DATE,
    reached_isa_landing BOOLEAN,
    reached_isa_info BOOLEAN,
    reached_isa_calculator BOOLEAN,
    reached_isa_apply_start BOOLEAN,
    reached_isa_personal_details BOOLEAN,
    reached_isa_investment_choice BOOLEAN,
    reached_isa_review BOOLEAN,
    reached_isa_submit BOOLEAN,
    reached_isa_confirmation BOOLEAN,
    funnel_drop_off_stage VARCHAR(100),
    device_category VARCHAR(50),
    traffic_source VARCHAR(100),
    traffic_medium VARCHAR(100)
);

CREATE TABLE IF NOT EXISTS ga4_isa_transitions (
    from_stage VARCHAR(100),
    to_stage VARCHAR(100),
    direction VARCHAR(20),
    transition_count BIGINT,
    unique_users BIGINT
);
""")
conn.commit()
cur.close()
conn.close()
print("All Lakebase tables created")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Sync Delta Tables to Lakebase

# COMMAND ----------

from pyspark.sql import functions as F

def sync_table(spark_table, pg_table, columns, batch_size=1000):
    """Sync a Spark table to Postgres using psycopg2 batch inserts."""
    df = spark.table(f"{CATALOG}.{SCHEMA}.{spark_table}").select(*columns)
    rows = df.collect()

    conn = get_pg_conn(PG_DB)
    cur = conn.cursor()
    cur.execute(f"TRUNCATE TABLE {pg_table}")

    placeholders = ", ".join(["%s"] * len(columns))
    col_names = ", ".join(columns)
    insert_sql = f"INSERT INTO {pg_table} ({col_names}) VALUES ({placeholders})"

    batch = []
    for row in rows:
        values = tuple(
            str(v) if isinstance(v, list) else v
            for v in row.asDict().values()
        )
        batch.append(values)
        if len(batch) >= batch_size:
            psycopg2.extras.execute_batch(cur, insert_sql, batch)
            batch = []

    if batch:
        psycopg2.extras.execute_batch(cur, insert_sql, batch)

    conn.commit()
    count = len(rows)
    cur.close()
    conn.close()
    print(f"  Synced {count:,} rows to {pg_table}")
    return count

# COMMAND ----------

# MAGIC %md
# MAGIC ### Sync ISA Journey Metrics

# COMMAND ----------

sync_table("isa_journey_metrics", "isa_journey_metrics", [
    "metric_date", "total_sessions", "isa_sessions", "isa_session_rate",
    "isa_applications_confirmed", "overall_conversion_rate",
    "avg_time_to_apply_seconds", "top_drop_off_stage"
])

# COMMAND ----------

# MAGIC %md
# MAGIC ### Sync Customer Churn Features

# COMMAND ----------

sync_table("customer_churn_features", "customer_churn_features", [
    "user_pseudo_id", "user_id", "feature_date", "sessions_last_7d",
    "sessions_last_30d", "days_since_last_visit", "withdrawal_pages_visited_30d",
    "complaint_pages_visited_30d", "churn_risk_score", "churn_risk_label",
    "device_category_primary"
])

# COMMAND ----------

# MAGIC %md
# MAGIC ### Sync Churn Alerts

# COMMAND ----------

alerts_df = spark.table(f"{CATALOG}.{SCHEMA}.churn_alerts").select(
    "alert_id", "user_id", "alert_timestamp", "churn_risk_score",
    F.concat_ws(", ", "risk_factors").alias("risk_factors"),
    "recommended_action", "alert_status", "assigned_agent"
)

rows = alerts_df.collect()
conn = get_pg_conn(PG_DB)
cur = conn.cursor()
cur.execute("TRUNCATE TABLE churn_alerts")
insert_sql = "INSERT INTO churn_alerts (alert_id, user_id, alert_timestamp, churn_risk_score, risk_factors, recommended_action, alert_status, assigned_agent) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)"
batch = [(r.alert_id, r.user_id, r.alert_timestamp, r.churn_risk_score, r.risk_factors, r.recommended_action, r.alert_status, r.assigned_agent) for r in rows]
psycopg2.extras.execute_batch(cur, insert_sql, batch)
conn.commit()
cur.close()
conn.close()
print(f"  Synced {len(batch):,} rows to churn_alerts")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Sync ISA Funnel

# COMMAND ----------

sync_table("ga4_isa_funnel", "ga4_isa_funnel", [
    "session_id", "user_pseudo_id", "session_date",
    "reached_isa_landing", "reached_isa_info", "reached_isa_calculator",
    "reached_isa_apply_start", "reached_isa_personal_details",
    "reached_isa_investment_choice", "reached_isa_review",
    "reached_isa_submit", "reached_isa_confirmation",
    "funnel_drop_off_stage", "device_category", "traffic_source", "traffic_medium"
])

# COMMAND ----------

# MAGIC %md
# MAGIC ### Sync ISA Transitions

# COMMAND ----------

sync_table("ga4_isa_transitions", "ga4_isa_transitions", [
    "from_stage", "to_stage", "direction", "transition_count", "unique_users"
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verification

# COMMAND ----------

conn = get_pg_conn(PG_DB)
cur = conn.cursor()
for table in ["isa_journey_metrics", "customer_churn_features", "churn_alerts", "ga4_isa_funnel", "ga4_isa_transitions"]:
    cur.execute(f"SELECT COUNT(*) FROM {table}")
    count = cur.fetchone()[0]
    print(f"  {table}: {count:,} rows in Lakebase")
cur.close()
conn.close()

print(f"\nAll tables synced to Lakebase!")
print(f"Lakebase host: {PG_HOST}")
print(f"Database: {PG_DB}")
