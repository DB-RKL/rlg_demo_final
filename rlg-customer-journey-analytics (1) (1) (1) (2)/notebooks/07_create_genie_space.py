# Databricks notebook source
# DBTITLE 1,Create Genie Space
# MAGIC %md
# MAGIC # Create Genie Space
# MAGIC Creates an AI/BI Genie space with all GA4 analytics tables so business users can ask natural language questions about ISA journey performance, customer churn, and session analytics.

# COMMAND ----------

# DBTITLE 1,Parameters
dbutils.widgets.text("catalog", "", "Catalog")
dbutils.widgets.text("schema", "ga4_analytics", "Schema")
dbutils.widgets.text("warehouse_id", "", "SQL Warehouse ID")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
WAREHOUSE_ID = dbutils.widgets.get("warehouse_id")
GENIE_SPACE_NAME = "Royal London GA4 Analytics"

# COMMAND ----------

# DBTITLE 1,Build space config and create via REST API
import json
import uuid
import random, datetime
from databricks.sdk import WorkspaceClient

def gen_id():
    t = int((datetime.datetime.now() - datetime.datetime(1582, 10, 15)).total_seconds() * 1e7)
    return f"{(t & 0xFFFFFFFFFFFF0000) | (1 << 12) | ((t & 0xFFFF) >> 4):016x}{random.getrandbits(62) | 0x8000000000000000:016x}"

w = WorkspaceClient()
current_user = w.current_user.me().user_name
parent_path = f"/Workspace/Users/{current_user}"

# --- Check if a Genie space with the same name already exists ---
try:
    existing_spaces = w.api_client.do("GET", "/api/2.0/genie/spaces")
    spaces_list = existing_spaces.get("spaces", [])
    existing = next((s for s in spaces_list if s.get("title") == GENIE_SPACE_NAME), None)
except Exception:
    existing = None

if existing:
    space_id = existing["space_id"]
    print(f"Genie space '{GENIE_SPACE_NAME}' already exists.")
    print(f"  Space ID : {space_id}")
    print(f"  URL      : https://{w.config.host}/genie/rooms/{space_id}")
else:
    # --- Build the serialized space configuration (v2 format) ---
    tables = sorted([
        {"identifier": f"{CATALOG}.{SCHEMA}.ga4_events_raw",
         "description": ["Raw GA4 event data including page views, clicks, and custom events"]},
        {"identifier": f"{CATALOG}.{SCHEMA}.ga4_sessions",
         "description": ["Session-level aggregations with device, traffic source, and ISA journey flags"]},
        {"identifier": f"{CATALOG}.{SCHEMA}.ga4_isa_funnel",
         "description": ["ISA application funnel tracking each stage from homepage to confirmation"]},
        {"identifier": f"{CATALOG}.{SCHEMA}.ga4_isa_transitions",
         "description": ["Stage-to-stage transition flows showing forward and backward navigation"]},
        {"identifier": f"{CATALOG}.{SCHEMA}.isa_journey_metrics",
         "description": ["Daily ISA journey KPIs including conversion rates and drop-off stages"]},
        {"identifier": f"{CATALOG}.{SCHEMA}.customer_churn_features",
         "description": ["Customer churn prediction features and risk scores"]},
    ], key=lambda t: t["identifier"])

    sample_questions = sorted([
        {"id": gen_id(), "question": ["What is the overall ISA application conversion rate?"]},
        {"id": gen_id(), "question": ["Which funnel stage has the highest drop-off?"]},
        {"id": gen_id(), "question": ["Show me daily ISA sessions over the last 30 days"]},
        {"id": gen_id(), "question": ["How many high-risk churn customers do we have?"]},
        {"id": gen_id(), "question": ["What are the top traffic sources driving ISA applications?"]},
    ], key=lambda q: q["id"])

    instr_id = gen_id()
    serialized_space = {
        "version": 2,
        "data_sources": {"tables": tables},
        "config": {"sample_questions": sample_questions},
        "instructions": {
            "text_instructions": [
                {
                    "id": instr_id,
                    "content": [
                        "This space contains GA4 web analytics data for Royal London's ISA "
                        "(Individual Savings Account) product journey. When asked about conversion "
                        "rates, calculate as the ratio of confirmations to sessions. Churn risk "
                        "scores range from 0 to 1, where scores above 0.7 are 'high risk'. Use "
                        "session_date or metric_date for time-based filtering."
                    ],
                }
            ],
        },
    }

    # --- Create the Genie space ---
    try:
        response = w.api_client.do(
            "POST",
            "/api/2.0/genie/spaces",
            body={
                "title": GENIE_SPACE_NAME,
                "description": "AI/BI Genie space for Royal London GA4 analytics \u2013 ISA journey, churn, and session insights.",
                "warehouse_id": WAREHOUSE_ID,
                "parent_path": parent_path,
                "serialized_space": json.dumps(serialized_space),
            },
        )
        space_id = response["space_id"]
        print(f"Genie space created successfully!")
        print(f"  Name     : {GENIE_SPACE_NAME}")
        print(f"  Space ID : {space_id}")
        print(f"  URL      : https://{w.config.host}/genie/rooms/{space_id}")
    except Exception as e:
        print(f"ERROR creating Genie space: {e}")
        raise

# Export for use by 00_run_all after %run
GENIE_SPACE_ID = space_id

# COMMAND ----------

# DBTITLE 1,Completion message
print(f"Genie space setup complete for {CATALOG}.{SCHEMA}")
