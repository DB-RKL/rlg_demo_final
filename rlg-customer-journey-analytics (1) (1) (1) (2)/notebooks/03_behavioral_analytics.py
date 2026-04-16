# Databricks notebook source
# MAGIC %md
# MAGIC # Behavioral Analytics & Churn Prevention
# MAGIC
# MAGIC This notebook demonstrates how Royal London Group can:
# MAGIC 1. **Combine** GA4 behavioral data with call center transcripts
# MAGIC 2. **Build customer-level features** for churn prediction
# MAGIC 3. **Identify at-risk customers** through behavioral signals
# MAGIC 4. **Generate alerts** for the contact center

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("catalog", "", "Catalog")
dbutils.widgets.text("schema", "ga4_analytics", "Schema")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 1: Customer Behavioral Feature Engineering

# COMMAND ----------

# MAGIC %md
# MAGIC ### Extract Page Categories from GA4 Events

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW user_page_behavior AS
# MAGIC WITH page_events AS (
# MAGIC   SELECT
# MAGIC     user_pseudo_id,
# MAGIC     user_id,
# MAGIC     TO_DATE(event_date, 'yyyyMMdd') AS event_date,
# MAGIC     try_element_at(filter(event_params, x -> x.key = 'page_location'), 1).value.string_value AS page_location,
# MAGIC     event_timestamp
# MAGIC   FROM ga4_events_raw
# MAGIC   WHERE event_name = 'page_view'
# MAGIC )
# MAGIC SELECT
# MAGIC   user_pseudo_id,
# MAGIC   user_id,
# MAGIC   event_date,
# MAGIC   page_location,
# MAGIC   CASE
# MAGIC     WHEN page_location LIKE '%/investments/isa%' OR page_location LIKE '%/isas%' THEN 'isa'
# MAGIC     WHEN page_location LIKE '%/support%' OR page_location LIKE '%/faq%' THEN 'support'
# MAGIC     WHEN page_location LIKE '%/complaints%' THEN 'complaints'
# MAGIC     WHEN page_location LIKE '%/withdrawal%' OR page_location LIKE '%/transfer-out%' THEN 'withdrawal'
# MAGIC     WHEN page_location LIKE '%/my-account%' THEN 'account'
# MAGIC     WHEN page_location LIKE '%/pensions%' THEN 'pensions'
# MAGIC     WHEN page_location LIKE '%/protection%' THEN 'protection'
# MAGIC     ELSE 'other'
# MAGIC   END AS page_category
# MAGIC FROM page_events

# COMMAND ----------

# MAGIC %md
# MAGIC ### Build Customer-Level Churn Features

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Build comprehensive churn feature table combining GA4 + call center data
# MAGIC INSERT OVERWRITE customer_churn_features
# MAGIC WITH reference_date AS (
# MAGIC   SELECT TO_DATE(MAX(event_date), 'yyyyMMdd') AS ref_date FROM ga4_events_raw
# MAGIC ),
# MAGIC -- Session-level metrics
# MAGIC user_sessions AS (
# MAGIC   SELECT
# MAGIC     user_pseudo_id,
# MAGIC     MAX(user_id) AS user_id,
# MAGIC     CONCAT(user_pseudo_id, '-', CAST(
# MAGIC       try_element_at(filter(event_params, x -> x.key = 'ga_session_id'), 1).value.int_value
# MAGIC     AS STRING)) AS session_id,
# MAGIC     TO_DATE(event_date, 'yyyyMMdd') AS session_date,
# MAGIC     COUNT(*) AS events_in_session,
# MAGIC     COUNT(CASE WHEN event_name = 'page_view' THEN 1 END) AS pages_in_session,
# MAGIC     (MAX(event_timestamp) - MIN(event_timestamp)) / 1000000 AS duration_seconds
# MAGIC   FROM ga4_events_raw
# MAGIC   GROUP BY user_pseudo_id,
# MAGIC     try_element_at(filter(event_params, x -> x.key = 'ga_session_id'), 1).value.int_value,
# MAGIC     event_date
# MAGIC ),
# MAGIC -- Aggregate session metrics per user
# MAGIC user_session_metrics AS (
# MAGIC   SELECT
# MAGIC     s.user_pseudo_id,
# MAGIC     MAX(s.user_id) AS user_id,
# MAGIC     r.ref_date AS feature_date,
# MAGIC     COUNT(CASE WHEN s.session_date >= DATE_SUB(r.ref_date, 7) THEN 1 END) AS sessions_last_7d,
# MAGIC     COUNT(CASE WHEN s.session_date >= DATE_SUB(r.ref_date, 30) THEN 1 END) AS sessions_last_30d,
# MAGIC     AVG(CASE WHEN s.session_date >= DATE_SUB(r.ref_date, 7) THEN s.duration_seconds END) AS avg_session_duration_7d,
# MAGIC     AVG(CASE WHEN s.session_date >= DATE_SUB(r.ref_date, 30) THEN s.duration_seconds END) AS avg_session_duration_30d,
# MAGIC     AVG(CASE WHEN s.session_date >= DATE_SUB(r.ref_date, 7) THEN s.pages_in_session END) AS pages_per_session_7d,
# MAGIC     AVG(CASE WHEN s.session_date >= DATE_SUB(r.ref_date, 30) THEN s.pages_in_session END) AS pages_per_session_30d,
# MAGIC     DATEDIFF(r.ref_date, MAX(s.session_date)) AS days_since_last_visit
# MAGIC   FROM user_sessions s
# MAGIC   CROSS JOIN reference_date r
# MAGIC   GROUP BY s.user_pseudo_id, r.ref_date
# MAGIC ),
# MAGIC -- Page category visits in last 30 days
# MAGIC user_page_categories AS (
# MAGIC   SELECT
# MAGIC     p.user_pseudo_id,
# MAGIC     COUNT(CASE WHEN p.page_category = 'isa' AND p.event_date >= DATE_SUB(r.ref_date, 30) THEN 1 END) AS isa_pages_30d,
# MAGIC     COUNT(CASE WHEN p.page_category = 'support' AND p.event_date >= DATE_SUB(r.ref_date, 30) THEN 1 END) AS support_pages_30d,
# MAGIC     COUNT(CASE WHEN p.page_category = 'complaints' AND p.event_date >= DATE_SUB(r.ref_date, 30) THEN 1 END) AS complaint_pages_30d,
# MAGIC     COUNT(CASE WHEN p.page_category = 'withdrawal' AND p.event_date >= DATE_SUB(r.ref_date, 30) THEN 1 END) AS withdrawal_pages_30d,
# MAGIC     COUNT(CASE WHEN p.page_category = 'account' AND p.event_date >= DATE_SUB(r.ref_date, 30) THEN 1 END) AS account_pages_30d
# MAGIC   FROM user_page_behavior p
# MAGIC   CROSS JOIN reference_date r
# MAGIC   GROUP BY p.user_pseudo_id
# MAGIC ),
# MAGIC -- Login events
# MAGIC user_logins AS (
# MAGIC   SELECT
# MAGIC     user_pseudo_id,
# MAGIC     COUNT(*) AS login_count_30d
# MAGIC   FROM ga4_events_raw e
# MAGIC   CROSS JOIN reference_date r
# MAGIC   WHERE event_name = 'login'
# MAGIC     AND TO_DATE(event_date, 'yyyyMMdd') >= DATE_SUB(r.ref_date, 30)
# MAGIC   GROUP BY user_pseudo_id
# MAGIC ),
# MAGIC -- Call center data
# MAGIC user_calls AS (
# MAGIC   SELECT
# MAGIC     user_id,
# MAGIC     TRUE AS has_called,
# MAGIC     AVG(sentiment_score) AS avg_sentiment,
# MAGIC     COLLECT_SET(call_type) AS call_topics,
# MAGIC     MAX(CASE WHEN mentions_leaving THEN 1 ELSE 0 END) AS mentioned_leaving,
# MAGIC     MAX(CASE WHEN mentions_competitor THEN 1 ELSE 0 END) AS mentioned_competitor,
# MAGIC     MAX(CASE WHEN is_complaint THEN 1 ELSE 0 END) AS has_complained
# MAGIC   FROM call_center_transcripts c
# MAGIC   CROSS JOIN reference_date r
# MAGIC   WHERE call_timestamp >= DATE_SUB(r.ref_date, 30)
# MAGIC   GROUP BY user_id
# MAGIC ),
# MAGIC -- Device info
# MAGIC user_device AS (
# MAGIC   SELECT
# MAGIC     user_pseudo_id,
# MAGIC     device.category AS device_category_primary,
# MAGIC     traffic_source.source AS traffic_source_primary
# MAGIC   FROM (
# MAGIC     SELECT *, ROW_NUMBER() OVER (PARTITION BY user_pseudo_id ORDER BY event_timestamp DESC) AS rn
# MAGIC     FROM ga4_events_raw
# MAGIC   )
# MAGIC   WHERE rn = 1
# MAGIC )
# MAGIC SELECT
# MAGIC   m.user_pseudo_id,
# MAGIC   m.user_id,
# MAGIC   m.feature_date,
# MAGIC   m.sessions_last_7d,
# MAGIC   m.sessions_last_30d,
# MAGIC   COALESCE(m.avg_session_duration_7d, 0) AS avg_session_duration_7d,
# MAGIC   COALESCE(m.avg_session_duration_30d, 0) AS avg_session_duration_30d,
# MAGIC   COALESCE(m.pages_per_session_7d, 0) AS pages_per_session_7d,
# MAGIC   COALESCE(m.pages_per_session_30d, 0) AS pages_per_session_30d,
# MAGIC   m.days_since_last_visit,
# MAGIC   COALESCE(p.isa_pages_30d, 0) AS isa_pages_visited_30d,
# MAGIC   COALESCE(p.support_pages_30d, 0) AS support_pages_visited_30d,
# MAGIC   0 AS faq_pages_visited_30d,
# MAGIC   COALESCE(p.complaint_pages_30d, 0) AS complaint_pages_visited_30d,
# MAGIC   COALESCE(p.withdrawal_pages_30d, 0) AS withdrawal_pages_visited_30d,
# MAGIC   COALESCE(l.login_count_30d, 0) AS login_count_30d,
# MAGIC   COALESCE(c.has_called, FALSE) AS has_called_contact_center,
# MAGIC   c.avg_sentiment AS call_sentiment_score,
# MAGIC   c.call_topics,
# MAGIC   d.device_category_primary,
# MAGIC   d.traffic_source_primary,
# MAGIC   -- Churn risk score: weighted combination of behavioral signals
# MAGIC   ROUND(
# MAGIC     LEAST(1.0, GREATEST(0.0,
# MAGIC       -- Negative signals (increase risk)
# MAGIC       (CASE WHEN m.days_since_last_visit > 14 THEN 0.15 WHEN m.days_since_last_visit > 7 THEN 0.08 ELSE 0 END) +
# MAGIC       (CASE WHEN COALESCE(p.withdrawal_pages_30d, 0) > 0 THEN 0.20 ELSE 0 END) +
# MAGIC       (CASE WHEN COALESCE(p.complaint_pages_30d, 0) > 0 THEN 0.15 ELSE 0 END) +
# MAGIC       (CASE WHEN COALESCE(c.mentioned_leaving, 0) = 1 THEN 0.25 ELSE 0 END) +
# MAGIC       (CASE WHEN COALESCE(c.mentioned_competitor, 0) = 1 THEN 0.15 ELSE 0 END) +
# MAGIC       (CASE WHEN COALESCE(c.has_complained, 0) = 1 THEN 0.10 ELSE 0 END) +
# MAGIC       (CASE WHEN COALESCE(c.avg_sentiment, 0) < -0.3 THEN 0.10 ELSE 0 END) +
# MAGIC       -- Engagement drop signal
# MAGIC       (CASE WHEN m.sessions_last_7d = 0 AND m.sessions_last_30d > 3 THEN 0.10 ELSE 0 END) +
# MAGIC       -- Positive signals (decrease risk)
# MAGIC       (CASE WHEN COALESCE(p.isa_pages_30d, 0) > 3 THEN -0.05 ELSE 0 END) +
# MAGIC       (CASE WHEN m.sessions_last_7d > 2 THEN -0.05 ELSE 0 END)
# MAGIC     )), 2
# MAGIC   ) AS churn_risk_score,
# MAGIC   CASE
# MAGIC     WHEN (CASE WHEN COALESCE(p.withdrawal_pages_30d, 0) > 0 THEN 0.20 ELSE 0 END) +
# MAGIC          (CASE WHEN COALESCE(c.mentioned_leaving, 0) = 1 THEN 0.25 ELSE 0 END) > 0.3 THEN 'high'
# MAGIC     WHEN m.days_since_last_visit > 14 OR COALESCE(p.complaint_pages_30d, 0) > 0 THEN 'medium'
# MAGIC     ELSE 'low'
# MAGIC   END AS churn_risk_label,
# MAGIC   FALSE AS is_churned
# MAGIC FROM user_session_metrics m
# MAGIC LEFT JOIN user_page_categories p ON m.user_pseudo_id = p.user_pseudo_id
# MAGIC LEFT JOIN user_logins l ON m.user_pseudo_id = l.user_pseudo_id
# MAGIC LEFT JOIN user_calls c ON m.user_id = c.user_id
# MAGIC LEFT JOIN user_device d ON m.user_pseudo_id = d.user_pseudo_id
# MAGIC WHERE m.user_id IS NOT NULL  -- Only score identified customers

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Churn risk distribution
# MAGIC SELECT
# MAGIC   churn_risk_label,
# MAGIC   COUNT(*) AS customers,
# MAGIC   ROUND(AVG(churn_risk_score), 3) AS avg_risk_score,
# MAGIC   ROUND(AVG(days_since_last_visit), 1) AS avg_days_since_visit,
# MAGIC   ROUND(AVG(sessions_last_30d), 1) AS avg_sessions_30d,
# MAGIC   SUM(CASE WHEN withdrawal_pages_visited_30d > 0 THEN 1 ELSE 0 END) AS visited_withdrawal,
# MAGIC   SUM(CASE WHEN complaint_pages_visited_30d > 0 THEN 1 ELSE 0 END) AS visited_complaints,
# MAGIC   SUM(CASE WHEN has_called_contact_center THEN 1 ELSE 0 END) AS called_contact_center
# MAGIC FROM customer_churn_features
# MAGIC GROUP BY churn_risk_label
# MAGIC ORDER BY avg_risk_score DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 2: Generate Churn Alerts

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Generate alerts for high-risk customers
# MAGIC INSERT OVERWRITE churn_alerts
# MAGIC SELECT
# MAGIC   UUID() AS alert_id,
# MAGIC   user_id,
# MAGIC   user_pseudo_id,
# MAGIC   CURRENT_TIMESTAMP() AS alert_timestamp,
# MAGIC   churn_risk_score,
# MAGIC   ARRAY_COMPACT(ARRAY(
# MAGIC     CASE WHEN withdrawal_pages_visited_30d > 0 THEN 'Visited withdrawal pages' END,
# MAGIC     CASE WHEN complaint_pages_visited_30d > 0 THEN 'Visited complaints pages' END,
# MAGIC     CASE WHEN days_since_last_visit > 14 THEN CONCAT('Inactive for ', days_since_last_visit, ' days') END,
# MAGIC     CASE WHEN has_called_contact_center AND call_sentiment_score < -0.3 THEN 'Negative call sentiment' END,
# MAGIC     CASE WHEN sessions_last_7d = 0 AND sessions_last_30d > 3 THEN 'Sudden engagement drop' END
# MAGIC   )) AS risk_factors,
# MAGIC   CASE
# MAGIC     WHEN churn_risk_score >= 0.5 THEN 'Immediate outbound call - retention offer'
# MAGIC     WHEN churn_risk_score >= 0.3 THEN 'Priority email - schedule review meeting'
# MAGIC     ELSE 'Add to nurture campaign'
# MAGIC   END AS recommended_action,
# MAGIC   'new' AS alert_status,
# MAGIC   NULL AS assigned_agent,
# MAGIC   NULL AS resolution_timestamp,
# MAGIC   NULL AS resolution_notes
# MAGIC FROM customer_churn_features
# MAGIC WHERE churn_risk_label IN ('high', 'medium')
# MAGIC   AND churn_risk_score >= 0.15

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Alert summary
# MAGIC SELECT
# MAGIC   recommended_action,
# MAGIC   COUNT(*) AS alert_count,
# MAGIC   ROUND(AVG(churn_risk_score), 3) AS avg_risk_score
# MAGIC FROM churn_alerts
# MAGIC GROUP BY recommended_action
# MAGIC ORDER BY avg_risk_score DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Top 20 highest risk customers with their risk factors
# MAGIC SELECT
# MAGIC   user_id,
# MAGIC   churn_risk_score,
# MAGIC   risk_factors,
# MAGIC   recommended_action
# MAGIC FROM churn_alerts
# MAGIC ORDER BY churn_risk_score DESC
# MAGIC LIMIT 20

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 3: Behavioral Segments

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Customer behavioral segments
# MAGIC SELECT
# MAGIC   CASE
# MAGIC     WHEN sessions_last_30d >= 8 AND avg_session_duration_30d > 120 THEN 'Power User'
# MAGIC     WHEN sessions_last_30d >= 4 THEN 'Regular Visitor'
# MAGIC     WHEN sessions_last_30d >= 1 THEN 'Occasional Visitor'
# MAGIC     WHEN days_since_last_visit <= 30 THEN 'Recent One-Timer'
# MAGIC     ELSE 'Dormant'
# MAGIC   END AS segment,
# MAGIC   COUNT(*) AS customers,
# MAGIC   ROUND(AVG(churn_risk_score), 3) AS avg_churn_risk,
# MAGIC   ROUND(AVG(sessions_last_30d), 1) AS avg_sessions,
# MAGIC   ROUND(AVG(days_since_last_visit), 0) AS avg_days_inactive,
# MAGIC   SUM(CASE WHEN isa_pages_visited_30d > 0 THEN 1 ELSE 0 END) AS isa_interested
# MAGIC FROM customer_churn_features
# MAGIC GROUP BY 1
# MAGIC ORDER BY avg_churn_risk DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC This notebook demonstrated:
# MAGIC 1. **Feature engineering** combining GA4 behavioral data with call center transcripts
# MAGIC 2. **Rule-based churn scoring** using weighted behavioral signals
# MAGIC 3. **Automated alert generation** with recommended actions for the contact center
# MAGIC 4. **Customer segmentation** based on engagement patterns
# MAGIC
# MAGIC **Next steps for Royal London Group:**
# MAGIC - Replace rule-based scoring with ML model (see notebook 04)
# MAGIC - Set up Databricks SQL Alerts for real-time notifications
# MAGIC - Connect alerts to CRM/contact center systems via API
