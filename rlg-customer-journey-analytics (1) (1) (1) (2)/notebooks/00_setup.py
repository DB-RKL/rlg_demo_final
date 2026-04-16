# Databricks notebook source
# MAGIC %md
# MAGIC # Royal London Group - GA4 Analytics Setup
# MAGIC This notebook creates the catalog, schema, and base tables for the GA4 analytics demo.

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Catalog")
dbutils.widgets.text("schema", "ga4_analytics", "Schema")
dbutils.widgets.text("app_name", "rlg-demo", "App Name")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
APP_NAME = dbutils.widgets.get("app_name")

# COMMAND ----------

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
spark.sql(f"USE SCHEMA {SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Bronze Tables (Raw GA4 Events)

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS ga4_events_raw (
  event_date STRING,
  event_timestamp BIGINT,
  event_name STRING,
  event_params ARRAY<STRUCT<
    key: STRING,
    value: STRUCT<
      string_value: STRING,
      int_value: BIGINT,
      float_value: DOUBLE,
      double_value: DOUBLE
    >
  >>,
  event_previous_timestamp BIGINT,
  event_value_in_usd DOUBLE,
  event_bundle_sequence_id BIGINT,
  event_server_timestamp_offset BIGINT,
  user_id STRING,
  user_pseudo_id STRING,
  privacy_info STRUCT<
    analytics_storage: STRING,
    ads_storage: STRING,
    uses_transient_token: STRING
  >,
  user_properties ARRAY<STRUCT<
    key: STRING,
    value: STRUCT<
      string_value: STRING,
      int_value: BIGINT,
      float_value: DOUBLE,
      double_value: DOUBLE,
      set_timestamp_micros: BIGINT
    >
  >>,
  user_first_touch_timestamp BIGINT,
  user_ltv STRUCT<
    revenue: DOUBLE,
    currency: STRING
  >,
  device STRUCT<
    category: STRING,
    mobile_brand_name: STRING,
    mobile_model_name: STRING,
    mobile_marketing_name: STRING,
    mobile_os_hardware_model: STRING,
    operating_system: STRING,
    operating_system_version: STRING,
    vendor_id: STRING,
    advertising_id: STRING,
    language: STRING,
    is_limited_ad_tracking: STRING,
    time_zone_offset_seconds: BIGINT,
    browser: STRING,
    browser_version: STRING,
    web_info: STRUCT<
      browser: STRING,
      browser_version: STRING,
      hostname: STRING
    >
  >,
  geo STRUCT<
    city: STRING,
    country: STRING,
    continent: STRING,
    region: STRING,
    sub_continent: STRING,
    metro: STRING
  >,
  app_info STRUCT<
    id: STRING,
    version: STRING,
    install_store: STRING,
    firebase_app_id: STRING,
    install_source: STRING
  >,
  traffic_source STRUCT<
    name: STRING,
    medium: STRING,
    source: STRING
  >,
  stream_id STRING,
  platform STRING,
  collected_traffic_source STRUCT<
    manual_campaign_id: STRING,
    manual_campaign_name: STRING,
    manual_source: STRING,
    manual_medium: STRING,
    manual_term: STRING,
    manual_content: STRING,
    gclid: STRING,
    dclid: STRING,
    srsltid: STRING
  >,
  is_active_user BOOLEAN
)
USING DELTA
COMMENT 'Raw GA4 events from BigQuery export schema'
TBLPROPERTIES ('quality' = 'bronze')
""")

print("Bronze table created: ga4_events_raw")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Silver Tables (Sessionised & Enriched)

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS ga4_sessions (
  session_id STRING,
  user_pseudo_id STRING,
  user_id STRING,
  session_start TIMESTAMP,
  session_end TIMESTAMP,
  session_duration_seconds BIGINT,
  event_count INT,
  page_views INT,
  unique_pages INT,
  landing_page STRING,
  exit_page STRING,
  traffic_source STRING,
  traffic_medium STRING,
  traffic_campaign STRING,
  device_category STRING,
  operating_system STRING,
  browser STRING,
  country STRING,
  city STRING,
  is_engaged_session BOOLEAN,
  engagement_time_seconds DOUBLE,
  is_isa_journey BOOLEAN,
  isa_journey_stage STRING,
  session_date DATE
)
USING DELTA
COMMENT 'Sessionised GA4 data with ISA journey flags'
TBLPROPERTIES ('quality' = 'silver')
""")

print("Silver table created: ga4_sessions")

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS ga4_isa_funnel (
  user_pseudo_id STRING,
  user_id STRING,
  session_id STRING,
  session_date DATE,
  reached_homepage BOOLEAN,
  reached_isa_landing BOOLEAN,
  reached_isa_info BOOLEAN,
  reached_isa_calculator BOOLEAN,
  reached_isa_apply_start BOOLEAN,
  reached_isa_personal_details BOOLEAN,
  reached_isa_investment_choice BOOLEAN,
  reached_isa_review BOOLEAN,
  reached_isa_submit BOOLEAN,
  reached_isa_confirmation BOOLEAN,
  funnel_drop_off_stage STRING,
  time_to_apply_seconds BIGINT,
  device_category STRING,
  traffic_source STRING,
  traffic_medium STRING
)
USING DELTA
COMMENT 'ISA application funnel tracking per session'
TBLPROPERTIES ('quality' = 'silver')
""")

print("Silver table created: ga4_isa_funnel")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Gold Tables (Aggregated Metrics)

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS isa_journey_metrics (
  metric_date DATE,
  total_sessions BIGINT,
  isa_sessions BIGINT,
  isa_session_rate DOUBLE,
  homepage_visits BIGINT,
  isa_landing_visits BIGINT,
  isa_calculator_uses BIGINT,
  isa_applications_started BIGINT,
  isa_applications_submitted BIGINT,
  isa_applications_confirmed BIGINT,
  overall_conversion_rate DOUBLE,
  calculator_to_apply_rate DOUBLE,
  apply_to_submit_rate DOUBLE,
  avg_time_to_apply_seconds DOUBLE,
  top_drop_off_stage STRING,
  top_drop_off_count BIGINT
)
USING DELTA
COMMENT 'Daily ISA journey aggregated metrics'
TBLPROPERTIES ('quality' = 'gold')
""")

print("Gold table created: isa_journey_metrics")

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS customer_churn_features (
  user_pseudo_id STRING,
  user_id STRING,
  feature_date DATE,
  sessions_last_7d INT,
  sessions_last_30d INT,
  avg_session_duration_7d DOUBLE,
  avg_session_duration_30d DOUBLE,
  pages_per_session_7d DOUBLE,
  pages_per_session_30d DOUBLE,
  days_since_last_visit INT,
  isa_pages_visited_30d INT,
  support_pages_visited_30d INT,
  faq_pages_visited_30d INT,
  complaint_pages_visited_30d INT,
  withdrawal_pages_visited_30d INT,
  login_count_30d INT,
  has_called_contact_center BOOLEAN,
  call_sentiment_score DOUBLE,
  call_topics ARRAY<STRING>,
  device_category_primary STRING,
  traffic_source_primary STRING,
  churn_risk_score DOUBLE,
  churn_risk_label STRING,
  is_churned BOOLEAN
)
USING DELTA
COMMENT 'Customer-level features for churn prediction'
TBLPROPERTIES ('quality' = 'gold')
""")

print("Gold table created: customer_churn_features")

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS call_center_transcripts (
  call_id STRING,
  user_id STRING,
  call_timestamp TIMESTAMP,
  call_duration_seconds INT,
  agent_id STRING,
  call_type STRING,
  summary STRING,
  sentiment_score DOUBLE,
  topics ARRAY<STRING>,
  resolution_status STRING,
  is_complaint BOOLEAN,
  mentions_leaving BOOLEAN,
  mentions_competitor BOOLEAN
)
USING DELTA
COMMENT 'Call center transcript summaries for behavioral analytics'
TBLPROPERTIES ('quality' = 'silver')
""")

print("Silver table created: call_center_transcripts")

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS churn_alerts (
  alert_id STRING,
  user_id STRING,
  user_pseudo_id STRING,
  alert_timestamp TIMESTAMP,
  churn_risk_score DOUBLE,
  risk_factors ARRAY<STRING>,
  recommended_action STRING,
  alert_status STRING,
  assigned_agent STRING,
  resolution_timestamp TIMESTAMP,
  resolution_notes STRING
)
USING DELTA
COMMENT 'Churn risk alerts sent to contact center'
TBLPROPERTIES ('quality' = 'gold')
""")

print("Gold table created: churn_alerts")

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS ga4_isa_transitions (
  from_stage STRING,
  to_stage STRING,
  direction STRING,
  transition_count BIGINT,
  unique_users BIGINT
)
USING DELTA
COMMENT 'ISA funnel stage transitions including forward and backward navigation'
TBLPROPERTIES ('quality' = 'gold')
""")

print("Gold table created: ga4_isa_transitions")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup Complete
# MAGIC All tables have been created.

# COMMAND ----------

display(spark.sql(f"SHOW TABLES IN {CATALOG}.{SCHEMA}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Grant App Service Principal Access

# COMMAND ----------

# DBTITLE 1,Grant App Service Principal Access
# Grant app SP access to catalog - works if app already exists (re-runs)
# On first deploy, this will be skipped and 00_run_all handles it after app creation
from databricks.sdk import WorkspaceClient

try:
    w = WorkspaceClient()
    app_info = w.apps.get(APP_NAME)
    sp_numeric_id = app_info.service_principal_id
    sp = w.service_principals.get(sp_numeric_id)
    sp_app_id = sp.application_id

    spark.sql(f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `{sp_app_id}`")
    spark.sql(f"GRANT USE SCHEMA ON SCHEMA {CATALOG}.{SCHEMA} TO `{sp_app_id}`")
    spark.sql(f"GRANT SELECT ON SCHEMA {CATALOG}.{SCHEMA} TO `{sp_app_id}`")
    print(f"Granted catalog access to app service principal: {sp.display_name} ({sp_app_id})")
except Exception as e:
    print(f"Note: Could not grant app SP access (app may not be deployed yet): {e}")
    print("Permissions will be granted automatically after app deployment in 00_run_all.")

# COMMAND ----------

print(f"\nSetup complete! All tables created in {CATALOG}.{SCHEMA}")
