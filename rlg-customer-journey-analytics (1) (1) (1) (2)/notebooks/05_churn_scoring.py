# Databricks notebook source
# MAGIC %md
# MAGIC # Real-Time Churn Scoring Pipeline
# MAGIC
# MAGIC This notebook can be scheduled to run daily/hourly to:
# MAGIC 1. Re-compute customer features from latest GA4 events
# MAGIC 2. Score customers using the registered ML model
# MAGIC 3. Generate new churn alerts for the contact center

# COMMAND ----------

import mlflow
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "", "Catalog")
dbutils.widgets.text("schema", "ga4_analytics", "Schema")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {SCHEMA}")

mlflow.set_registry_uri("databricks-uc")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Latest Model

# COMMAND ----------

model_name = f"{CATALOG}.{SCHEMA}.churn_prediction_model"

try:
    model = mlflow.sklearn.load_model(f"models:/{model_name}/1")
    print(f"Loaded model: {model_name}")
except Exception as e:
    print(f"Model not found - run notebook 04 first: {e}")
    dbutils.notebook.exit("Model not found")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Score Customers

# COMMAND ----------

# Load current features
features_df = spark.table("customer_churn_features").toPandas()

feature_cols = [
    "sessions_last_7d", "sessions_last_30d",
    "avg_session_duration_7d", "avg_session_duration_30d",
    "pages_per_session_7d", "pages_per_session_30d",
    "days_since_last_visit",
    "isa_pages_visited_30d", "support_pages_visited_30d",
    "complaint_pages_visited_30d", "withdrawal_pages_visited_30d",
    "login_count_30d",
    "has_called_contact_center",
]

from sklearn.preprocessing import LabelEncoder
le = LabelEncoder()
features_df["device_encoded"] = le.fit_transform(features_df["device_category_primary"].fillna("unknown"))
feature_cols.append("device_encoded")

X = features_df[feature_cols].fillna(0)
scores = model.predict_proba(X)[:, 1]

features_df["churn_risk_score"] = scores
features_df["churn_risk_label"] = ["high" if s > 0.5 else "medium" if s > 0.3 else "low" for s in scores]

print(f"Scored {len(features_df)} customers")
print(f"High risk: {(features_df['churn_risk_label'] == 'high').sum()}")
print(f"Medium risk: {(features_df['churn_risk_label'] == 'medium').sum()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate New Alerts

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Generate fresh alerts for high-risk customers not already alerted
# MAGIC INSERT INTO churn_alerts
# MAGIC SELECT
# MAGIC   UUID() AS alert_id,
# MAGIC   cf.user_id,
# MAGIC   cf.user_pseudo_id,
# MAGIC   CURRENT_TIMESTAMP() AS alert_timestamp,
# MAGIC   cf.churn_risk_score,
# MAGIC   ARRAY_COMPACT(ARRAY(
# MAGIC     CASE WHEN cf.withdrawal_pages_visited_30d > 0 THEN 'Visited withdrawal pages' END,
# MAGIC     CASE WHEN cf.complaint_pages_visited_30d > 0 THEN 'Visited complaints pages' END,
# MAGIC     CASE WHEN cf.days_since_last_visit > 14 THEN CONCAT('Inactive for ', cf.days_since_last_visit, ' days') END,
# MAGIC     CASE WHEN cf.has_called_contact_center AND cf.call_sentiment_score < -0.3 THEN 'Negative call sentiment' END
# MAGIC   )) AS risk_factors,
# MAGIC   CASE
# MAGIC     WHEN cf.churn_risk_score >= 0.5 THEN 'Immediate outbound call - retention offer'
# MAGIC     WHEN cf.churn_risk_score >= 0.3 THEN 'Priority email - schedule review meeting'
# MAGIC     ELSE 'Add to nurture campaign'
# MAGIC   END AS recommended_action,
# MAGIC   'new' AS alert_status,
# MAGIC   NULL AS assigned_agent,
# MAGIC   NULL AS resolution_timestamp,
# MAGIC   NULL AS resolution_notes
# MAGIC FROM customer_churn_features cf
# MAGIC LEFT JOIN churn_alerts ca
# MAGIC   ON cf.user_id = ca.user_id
# MAGIC   AND ca.alert_status = 'new'
# MAGIC   AND ca.alert_timestamp >= DATE_SUB(CURRENT_TIMESTAMP(), 1)
# MAGIC WHERE cf.churn_risk_label IN ('high', 'medium')
# MAGIC   AND cf.churn_risk_score >= 0.25
# MAGIC   AND ca.alert_id IS NULL  -- No existing recent alert

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT alert_status, COUNT(*) AS count, ROUND(AVG(churn_risk_score), 3) AS avg_score
# MAGIC FROM churn_alerts
# MAGIC GROUP BY alert_status

# COMMAND ----------

print("Churn scoring pipeline complete")
