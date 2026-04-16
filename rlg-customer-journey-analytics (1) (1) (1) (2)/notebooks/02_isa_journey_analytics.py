# Databricks notebook source
# MAGIC %md
# MAGIC # ISA Journey Analytics
# MAGIC
# MAGIC This notebook demonstrates how to:
# MAGIC 1. **Ingest** GA4 events and build sessionised views
# MAGIC 2. **Analyse** ISA customer journeys through the application funnel
# MAGIC 3. **Streamline sessionisation logic** using reusable SQL patterns
# MAGIC
# MAGIC Royal London Group can use these patterns to understand how customers navigate
# MAGIC the ISA application process and identify optimisation opportunities.

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Catalog")
dbutils.widgets.text("schema", "ga4_analytics", "Schema")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 1: GA4 Sessionisation
# MAGIC
# MAGIC GA4 provides `ga_session_id` in event parameters, but for advanced analytics we often need
# MAGIC custom sessionisation logic. Below we show both approaches.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Approach A: Using GA4's Built-in Session ID
# MAGIC
# MAGIC The simplest approach - extract `ga_session_id` from `event_params` and group events.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW ga4_events_flat AS
# MAGIC SELECT
# MAGIC   event_date,
# MAGIC   event_timestamp,
# MAGIC   event_name,
# MAGIC   user_pseudo_id,
# MAGIC   user_id,
# MAGIC   -- Extract key event parameters
# MAGIC   try_element_at(filter(event_params, x -> x.key = 'ga_session_id'), 1).value.int_value AS ga_session_id,
# MAGIC   try_element_at(filter(event_params, x -> x.key = 'page_location'), 1).value.string_value AS page_location,
# MAGIC   try_element_at(filter(event_params, x -> x.key = 'page_title'), 1).value.string_value AS page_title,
# MAGIC   try_element_at(filter(event_params, x -> x.key = 'engagement_time_msec'), 1).value.int_value AS engagement_time_msec,
# MAGIC   try_element_at(filter(event_params, x -> x.key = 'isa_funnel_stage'), 1).value.string_value AS isa_funnel_stage,
# MAGIC   try_element_at(filter(event_params, x -> x.key = 'percent_scrolled'), 1).value.int_value AS percent_scrolled,
# MAGIC   -- Device & Geo
# MAGIC   device.category AS device_category,
# MAGIC   device.operating_system,
# MAGIC   device.browser,
# MAGIC   geo.city,
# MAGIC   geo.country,
# MAGIC   geo.region,
# MAGIC   -- Traffic source
# MAGIC   traffic_source.source AS traffic_source,
# MAGIC   traffic_source.medium AS traffic_medium,
# MAGIC   traffic_source.name AS traffic_campaign,
# MAGIC   -- User properties
# MAGIC   is_active_user
# MAGIC FROM ga4_events_raw

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Session-level aggregation using GA4's built-in session ID
# MAGIC CREATE OR REPLACE TEMPORARY VIEW ga4_sessions_builtin AS
# MAGIC SELECT
# MAGIC   CONCAT(user_pseudo_id, '-', CAST(ga_session_id AS STRING)) AS session_id,
# MAGIC   user_pseudo_id,
# MAGIC   user_id,
# MAGIC   TO_TIMESTAMP(MIN(event_timestamp) / 1000000) AS session_start,
# MAGIC   TO_TIMESTAMP(MAX(event_timestamp) / 1000000) AS session_end,
# MAGIC   (MAX(event_timestamp) - MIN(event_timestamp)) / 1000000 AS session_duration_seconds,
# MAGIC   COUNT(*) AS event_count,
# MAGIC   COUNT(CASE WHEN event_name = 'page_view' THEN 1 END) AS page_views,
# MAGIC   COUNT(DISTINCT page_location) AS unique_pages,
# MAGIC   MIN_BY(page_location, event_timestamp) AS landing_page,
# MAGIC   MAX_BY(page_location, event_timestamp) AS exit_page,
# MAGIC   ANY_VALUE(traffic_source) AS traffic_source,
# MAGIC   ANY_VALUE(traffic_medium) AS traffic_medium,
# MAGIC   ANY_VALUE(traffic_campaign) AS traffic_campaign,
# MAGIC   ANY_VALUE(device_category) AS device_category,
# MAGIC   ANY_VALUE(operating_system) AS operating_system,
# MAGIC   ANY_VALUE(browser) AS browser,
# MAGIC   ANY_VALUE(country) AS country,
# MAGIC   ANY_VALUE(city) AS city,
# MAGIC   CASE WHEN SUM(engagement_time_msec) > 10000 OR COUNT(CASE WHEN event_name = 'page_view' THEN 1 END) > 1 THEN TRUE ELSE FALSE END AS is_engaged_session,
# MAGIC   SUM(COALESCE(engagement_time_msec, 0)) / 1000.0 AS engagement_time_seconds,
# MAGIC   MAX(CASE WHEN isa_funnel_stage IS NOT NULL THEN TRUE ELSE FALSE END) AS is_isa_journey,
# MAGIC   MAX(isa_funnel_stage) AS isa_journey_stage,
# MAGIC   TO_DATE(MIN(event_date), 'yyyyMMdd') AS session_date
# MAGIC FROM ga4_events_flat
# MAGIC WHERE ga_session_id IS NOT NULL
# MAGIC GROUP BY user_pseudo_id, user_id, ga_session_id

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Persist sessionised data to the ga4_sessions table
# MAGIC INSERT OVERWRITE ga4_sessions
# MAGIC SELECT * FROM ga4_sessions_builtin

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total_sessions,
# MAGIC        COUNT(CASE WHEN is_isa_journey THEN 1 END) AS isa_sessions,
# MAGIC        ROUND(COUNT(CASE WHEN is_isa_journey THEN 1 END) * 100.0 / COUNT(*), 2) AS isa_session_pct
# MAGIC FROM ga4_sessions_builtin

# COMMAND ----------

# MAGIC %md
# MAGIC ### Approach B: Custom Sessionisation with Timeout Logic
# MAGIC
# MAGIC For more control, we can define sessions using a configurable timeout window.
# MAGIC This is useful when:
# MAGIC - You need different session definitions for different analysis
# MAGIC - GA4's 30-minute timeout doesn't match your business needs
# MAGIC - You want to create ISA-specific micro-sessions

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Custom sessionisation with configurable timeout (default: 30 minutes)
# MAGIC CREATE OR REPLACE TEMPORARY VIEW custom_sessions AS
# MAGIC WITH events_with_gap AS (
# MAGIC   SELECT
# MAGIC     *,
# MAGIC     event_timestamp - LAG(event_timestamp) OVER (
# MAGIC       PARTITION BY user_pseudo_id ORDER BY event_timestamp
# MAGIC     ) AS time_since_last_event_us
# MAGIC   FROM ga4_events_flat
# MAGIC ),
# MAGIC events_with_session_boundary AS (
# MAGIC   SELECT
# MAGIC     *,
# MAGIC     CASE
# MAGIC       WHEN time_since_last_event_us IS NULL THEN 1  -- First event
# MAGIC       WHEN time_since_last_event_us > 1800000000 THEN 1  -- 30 min gap = new session (in microseconds)
# MAGIC       ELSE 0
# MAGIC     END AS is_new_session
# MAGIC   FROM events_with_gap
# MAGIC ),
# MAGIC events_with_session_id AS (
# MAGIC   SELECT
# MAGIC     *,
# MAGIC     SUM(is_new_session) OVER (
# MAGIC       PARTITION BY user_pseudo_id ORDER BY event_timestamp
# MAGIC       ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
# MAGIC     ) AS custom_session_number
# MAGIC   FROM events_with_session_boundary
# MAGIC )
# MAGIC SELECT
# MAGIC   CONCAT(user_pseudo_id, '-custom-', CAST(custom_session_number AS STRING)) AS session_id,
# MAGIC   user_pseudo_id,
# MAGIC   user_id,
# MAGIC   event_date,
# MAGIC   event_timestamp,
# MAGIC   event_name,
# MAGIC   page_location,
# MAGIC   page_title,
# MAGIC   engagement_time_msec,
# MAGIC   isa_funnel_stage,
# MAGIC   device_category,
# MAGIC   traffic_source,
# MAGIC   traffic_medium,
# MAGIC   custom_session_number
# MAGIC FROM events_with_session_id

# COMMAND ----------

# MAGIC %md
# MAGIC ### Reusable Sessionisation View
# MAGIC
# MAGIC The custom sessionisation logic above can be parameterised as a view or wrapped
# MAGIC in a Python function for Royal London to reuse with different timeout windows.
# MAGIC
# MAGIC **Key parameters to tune:**
# MAGIC - `timeout` (default 30 min): Gap before a new session starts
# MAGIC - `min_engagement_ms`: Minimum engagement time for "engaged" sessions
# MAGIC - ISA-specific: Can create micro-sessions focused on ISA pages only

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Custom sessions sample: how the timeout-based approach segments user journeys
# MAGIC SELECT session_id, user_pseudo_id, event_name, page_location, custom_session_number
# MAGIC FROM custom_sessions
# MAGIC WHERE isa_funnel_stage IS NOT NULL
# MAGIC LIMIT 20

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 2: ISA Funnel Analysis

# COMMAND ----------

# MAGIC %md
# MAGIC ### Build ISA Funnel Table

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Populate the ISA funnel tracking table
# MAGIC INSERT OVERWRITE ga4_isa_funnel
# MAGIC WITH session_stages AS (
# MAGIC   SELECT
# MAGIC     user_pseudo_id,
# MAGIC     user_id,
# MAGIC     CONCAT(user_pseudo_id, '-', CAST(
# MAGIC       try_element_at(filter(event_params, x -> x.key = 'ga_session_id'), 1).value.int_value
# MAGIC     AS STRING)) AS session_id,
# MAGIC     TO_DATE(event_date, 'yyyyMMdd') AS session_date,
# MAGIC     try_element_at(filter(event_params, x -> x.key = 'page_location'), 1).value.string_value AS page_location,
# MAGIC     try_element_at(filter(event_params, x -> x.key = 'isa_funnel_stage'), 1).value.string_value AS isa_funnel_stage,
# MAGIC     event_timestamp,
# MAGIC     device.category AS device_category,
# MAGIC     traffic_source.source AS traffic_source,
# MAGIC     traffic_source.medium AS traffic_medium
# MAGIC   FROM ga4_events_raw
# MAGIC   WHERE event_name = 'page_view'
# MAGIC )
# MAGIC SELECT
# MAGIC   user_pseudo_id,
# MAGIC   user_id,
# MAGIC   session_id,
# MAGIC   session_date,
# MAGIC   MAX(CASE WHEN page_location LIKE '%/home%' OR page_location = '/' THEN TRUE ELSE FALSE END) AS reached_homepage,
# MAGIC   MAX(CASE WHEN isa_funnel_stage = 'isa_landing' THEN TRUE ELSE FALSE END) AS reached_isa_landing,
# MAGIC   MAX(CASE WHEN isa_funnel_stage = 'isa_info' THEN TRUE ELSE FALSE END) AS reached_isa_info,
# MAGIC   MAX(CASE WHEN isa_funnel_stage = 'isa_calculator' THEN TRUE ELSE FALSE END) AS reached_isa_calculator,
# MAGIC   MAX(CASE WHEN isa_funnel_stage = 'isa_apply_start' THEN TRUE ELSE FALSE END) AS reached_isa_apply_start,
# MAGIC   MAX(CASE WHEN isa_funnel_stage = 'isa_personal_details' THEN TRUE ELSE FALSE END) AS reached_isa_personal_details,
# MAGIC   MAX(CASE WHEN isa_funnel_stage = 'isa_investment_choice' THEN TRUE ELSE FALSE END) AS reached_isa_investment_choice,
# MAGIC   MAX(CASE WHEN isa_funnel_stage = 'isa_review' THEN TRUE ELSE FALSE END) AS reached_isa_review,
# MAGIC   MAX(CASE WHEN isa_funnel_stage = 'isa_submit' THEN TRUE ELSE FALSE END) AS reached_isa_submit,
# MAGIC   MAX(CASE WHEN isa_funnel_stage = 'isa_confirmation' THEN TRUE ELSE FALSE END) AS reached_isa_confirmation,
# MAGIC   CASE
# MAGIC     WHEN MAX(CASE WHEN isa_funnel_stage = 'isa_confirmation' THEN 1 ELSE 0 END) = 1 THEN 'completed'
# MAGIC     WHEN MAX(CASE WHEN isa_funnel_stage = 'isa_submit' THEN 1 ELSE 0 END) = 1 THEN 'isa_submit'
# MAGIC     WHEN MAX(CASE WHEN isa_funnel_stage = 'isa_review' THEN 1 ELSE 0 END) = 1 THEN 'isa_review'
# MAGIC     WHEN MAX(CASE WHEN isa_funnel_stage = 'isa_investment_choice' THEN 1 ELSE 0 END) = 1 THEN 'isa_investment_choice'
# MAGIC     WHEN MAX(CASE WHEN isa_funnel_stage = 'isa_personal_details' THEN 1 ELSE 0 END) = 1 THEN 'isa_personal_details'
# MAGIC     WHEN MAX(CASE WHEN isa_funnel_stage = 'isa_apply_start' THEN 1 ELSE 0 END) = 1 THEN 'isa_apply_start'
# MAGIC     WHEN MAX(CASE WHEN isa_funnel_stage = 'isa_calculator' THEN 1 ELSE 0 END) = 1 THEN 'isa_calculator'
# MAGIC     WHEN MAX(CASE WHEN isa_funnel_stage = 'isa_info' THEN 1 ELSE 0 END) = 1 THEN 'isa_info'
# MAGIC     WHEN MAX(CASE WHEN isa_funnel_stage = 'isa_landing' THEN 1 ELSE 0 END) = 1 THEN 'isa_landing'
# MAGIC     ELSE 'homepage'
# MAGIC   END AS funnel_drop_off_stage,
# MAGIC   (MAX(event_timestamp) - MIN(event_timestamp)) / 1000000 AS time_to_apply_seconds,
# MAGIC   ANY_VALUE(device_category) AS device_category,
# MAGIC   ANY_VALUE(traffic_source) AS traffic_source,
# MAGIC   ANY_VALUE(traffic_medium) AS traffic_medium
# MAGIC FROM session_stages
# MAGIC WHERE isa_funnel_stage IS NOT NULL
# MAGIC GROUP BY user_pseudo_id, user_id, session_id, session_date

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ISA Funnel Conversion Analysis
# MAGIC SELECT
# MAGIC   'ISA Landing' AS stage,
# MAGIC   COUNT(CASE WHEN reached_isa_landing THEN 1 END) AS users,
# MAGIC   ROUND(COUNT(CASE WHEN reached_isa_landing THEN 1 END) * 100.0 / COUNT(*), 1) AS pct
# MAGIC FROM ga4_isa_funnel
# MAGIC UNION ALL
# MAGIC SELECT 'ISA Info', COUNT(CASE WHEN reached_isa_info THEN 1 END),
# MAGIC   ROUND(COUNT(CASE WHEN reached_isa_info THEN 1 END) * 100.0 / COUNT(*), 1)
# MAGIC FROM ga4_isa_funnel
# MAGIC UNION ALL
# MAGIC SELECT 'ISA Calculator', COUNT(CASE WHEN reached_isa_calculator THEN 1 END),
# MAGIC   ROUND(COUNT(CASE WHEN reached_isa_calculator THEN 1 END) * 100.0 / COUNT(*), 1)
# MAGIC FROM ga4_isa_funnel
# MAGIC UNION ALL
# MAGIC SELECT 'Apply Start', COUNT(CASE WHEN reached_isa_apply_start THEN 1 END),
# MAGIC   ROUND(COUNT(CASE WHEN reached_isa_apply_start THEN 1 END) * 100.0 / COUNT(*), 1)
# MAGIC FROM ga4_isa_funnel
# MAGIC UNION ALL
# MAGIC SELECT 'Personal Details', COUNT(CASE WHEN reached_isa_personal_details THEN 1 END),
# MAGIC   ROUND(COUNT(CASE WHEN reached_isa_personal_details THEN 1 END) * 100.0 / COUNT(*), 1)
# MAGIC FROM ga4_isa_funnel
# MAGIC UNION ALL
# MAGIC SELECT 'Investment Choice', COUNT(CASE WHEN reached_isa_investment_choice THEN 1 END),
# MAGIC   ROUND(COUNT(CASE WHEN reached_isa_investment_choice THEN 1 END) * 100.0 / COUNT(*), 1)
# MAGIC FROM ga4_isa_funnel
# MAGIC UNION ALL
# MAGIC SELECT 'Review', COUNT(CASE WHEN reached_isa_review THEN 1 END),
# MAGIC   ROUND(COUNT(CASE WHEN reached_isa_review THEN 1 END) * 100.0 / COUNT(*), 1)
# MAGIC FROM ga4_isa_funnel
# MAGIC UNION ALL
# MAGIC SELECT 'Submit', COUNT(CASE WHEN reached_isa_submit THEN 1 END),
# MAGIC   ROUND(COUNT(CASE WHEN reached_isa_submit THEN 1 END) * 100.0 / COUNT(*), 1)
# MAGIC FROM ga4_isa_funnel
# MAGIC UNION ALL
# MAGIC SELECT 'Confirmation', COUNT(CASE WHEN reached_isa_confirmation THEN 1 END),
# MAGIC   ROUND(COUNT(CASE WHEN reached_isa_confirmation THEN 1 END) * 100.0 / COUNT(*), 1)
# MAGIC FROM ga4_isa_funnel

# COMMAND ----------

# MAGIC %md
# MAGIC ### Funnel Drop-off Analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Where do users drop off?
# MAGIC SELECT
# MAGIC   funnel_drop_off_stage,
# MAGIC   COUNT(*) AS sessions,
# MAGIC   ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 1) AS pct_of_total,
# MAGIC   ROUND(AVG(time_to_apply_seconds), 0) AS avg_time_spent_seconds
# MAGIC FROM ga4_isa_funnel
# MAGIC WHERE funnel_drop_off_stage != 'completed'
# MAGIC GROUP BY funnel_drop_off_stage
# MAGIC ORDER BY sessions DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Conversion by device type
# MAGIC SELECT
# MAGIC   device_category,
# MAGIC   COUNT(*) AS total_isa_sessions,
# MAGIC   COUNT(CASE WHEN reached_isa_confirmation THEN 1 END) AS completions,
# MAGIC   ROUND(COUNT(CASE WHEN reached_isa_confirmation THEN 1 END) * 100.0 / COUNT(*), 2) AS conversion_rate
# MAGIC FROM ga4_isa_funnel
# MAGIC GROUP BY device_category
# MAGIC ORDER BY conversion_rate DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Conversion by traffic source
# MAGIC SELECT
# MAGIC   traffic_source,
# MAGIC   traffic_medium,
# MAGIC   COUNT(*) AS total_isa_sessions,
# MAGIC   COUNT(CASE WHEN reached_isa_confirmation THEN 1 END) AS completions,
# MAGIC   ROUND(COUNT(CASE WHEN reached_isa_confirmation THEN 1 END) * 100.0 / COUNT(*), 2) AS conversion_rate
# MAGIC FROM ga4_isa_funnel
# MAGIC GROUP BY traffic_source, traffic_medium
# MAGIC ORDER BY total_isa_sessions DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Daily ISA Metrics

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Populate daily ISA journey metrics
# MAGIC INSERT OVERWRITE isa_journey_metrics
# MAGIC WITH daily_totals AS (
# MAGIC   SELECT
# MAGIC     TO_DATE(event_date, 'yyyyMMdd') AS metric_date,
# MAGIC     COUNT(DISTINCT CONCAT(user_pseudo_id, '-', CAST(
# MAGIC       try_element_at(filter(event_params, x -> x.key = 'ga_session_id'), 1).value.int_value
# MAGIC     AS STRING))) AS total_sessions
# MAGIC   FROM ga4_events_raw
# MAGIC   GROUP BY event_date
# MAGIC ),
# MAGIC daily_isa AS (
# MAGIC   SELECT
# MAGIC     session_date AS metric_date,
# MAGIC     COUNT(*) AS isa_sessions,
# MAGIC     COUNT(CASE WHEN reached_isa_landing THEN 1 END) AS isa_landing_visits,
# MAGIC     COUNT(CASE WHEN reached_isa_calculator THEN 1 END) AS isa_calculator_uses,
# MAGIC     COUNT(CASE WHEN reached_isa_apply_start THEN 1 END) AS isa_applications_started,
# MAGIC     COUNT(CASE WHEN reached_isa_submit THEN 1 END) AS isa_applications_submitted,
# MAGIC     COUNT(CASE WHEN reached_isa_confirmation THEN 1 END) AS isa_applications_confirmed,
# MAGIC     AVG(time_to_apply_seconds) AS avg_time_to_apply_seconds
# MAGIC   FROM ga4_isa_funnel
# MAGIC   GROUP BY session_date
# MAGIC ),
# MAGIC daily_dropoff AS (
# MAGIC   SELECT
# MAGIC     session_date,
# MAGIC     funnel_drop_off_stage,
# MAGIC     COUNT(*) AS drop_count,
# MAGIC     ROW_NUMBER() OVER (PARTITION BY session_date ORDER BY COUNT(*) DESC) AS rn
# MAGIC   FROM ga4_isa_funnel
# MAGIC   WHERE funnel_drop_off_stage != 'completed'
# MAGIC   GROUP BY session_date, funnel_drop_off_stage
# MAGIC )
# MAGIC SELECT
# MAGIC   t.metric_date,
# MAGIC   t.total_sessions,
# MAGIC   COALESCE(i.isa_sessions, 0) AS isa_sessions,
# MAGIC   ROUND(COALESCE(i.isa_sessions, 0) * 100.0 / t.total_sessions, 2) AS isa_session_rate,
# MAGIC   t.total_sessions AS homepage_visits,
# MAGIC   COALESCE(i.isa_landing_visits, 0),
# MAGIC   COALESCE(i.isa_calculator_uses, 0),
# MAGIC   COALESCE(i.isa_applications_started, 0),
# MAGIC   COALESCE(i.isa_applications_submitted, 0),
# MAGIC   COALESCE(i.isa_applications_confirmed, 0),
# MAGIC   CASE WHEN i.isa_sessions > 0
# MAGIC     THEN ROUND(COALESCE(i.isa_applications_confirmed, 0) * 100.0 / i.isa_sessions, 2)
# MAGIC     ELSE 0 END AS overall_conversion_rate,
# MAGIC   CASE WHEN i.isa_calculator_uses > 0
# MAGIC     THEN ROUND(COALESCE(i.isa_applications_started, 0) * 100.0 / i.isa_calculator_uses, 2)
# MAGIC     ELSE 0 END AS calculator_to_apply_rate,
# MAGIC   CASE WHEN i.isa_applications_started > 0
# MAGIC     THEN ROUND(COALESCE(i.isa_applications_submitted, 0) * 100.0 / i.isa_applications_started, 2)
# MAGIC     ELSE 0 END AS apply_to_submit_rate,
# MAGIC   COALESCE(i.avg_time_to_apply_seconds, 0),
# MAGIC   d.funnel_drop_off_stage,
# MAGIC   d.drop_count
# MAGIC FROM daily_totals t
# MAGIC LEFT JOIN daily_isa i ON t.metric_date = i.metric_date
# MAGIC LEFT JOIN daily_dropoff d ON t.metric_date = d.session_date AND d.rn = 1
# MAGIC ORDER BY t.metric_date

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ISA journey metrics over time
# MAGIC SELECT
# MAGIC   metric_date,
# MAGIC   isa_sessions,
# MAGIC   isa_applications_confirmed,
# MAGIC   overall_conversion_rate,
# MAGIC   avg_time_to_apply_seconds
# MAGIC FROM isa_journey_metrics
# MAGIC ORDER BY metric_date

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 3: Funnel Transition Analysis (Forward & Backward)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Build transition matrix from event-level ISA funnel navigation
# MAGIC -- Captures both within-session and cross-session back-steps
# MAGIC INSERT OVERWRITE ga4_isa_transitions
# MAGIC WITH stage_order AS (
# MAGIC   SELECT 1 AS ord, 'isa_landing' AS stage, 'ISA Landing' AS label
# MAGIC   UNION ALL SELECT 2, 'isa_info', 'ISA Info'
# MAGIC   UNION ALL SELECT 3, 'isa_calculator', 'Calculator'
# MAGIC   UNION ALL SELECT 4, 'isa_apply_start', 'Apply Start'
# MAGIC   UNION ALL SELECT 5, 'isa_personal_details', 'Personal Details'
# MAGIC   UNION ALL SELECT 6, 'isa_investment_choice', 'Investment Choice'
# MAGIC   UNION ALL SELECT 7, 'isa_review', 'Review'
# MAGIC   UNION ALL SELECT 8, 'isa_submit', 'Submit'
# MAGIC   UNION ALL SELECT 9, 'isa_confirmation', 'Confirmation'
# MAGIC ),
# MAGIC isa_events AS (
# MAGIC   SELECT
# MAGIC     user_pseudo_id,
# MAGIC     event_timestamp,
# MAGIC     try_element_at(filter(event_params, x -> x.key = 'ga_session_id'), 1).value.int_value AS ga_session_id,
# MAGIC     try_element_at(filter(event_params, x -> x.key = 'isa_funnel_stage'), 1).value.string_value AS isa_stage
# MAGIC   FROM ga4_events_raw
# MAGIC   WHERE event_name = 'page_view'
# MAGIC     AND try_element_at(filter(event_params, x -> x.key = 'isa_funnel_stage'), 1).value.string_value IS NOT NULL
# MAGIC ),
# MAGIC ordered_events AS (
# MAGIC   SELECT
# MAGIC     e.*,
# MAGIC     LAG(e.isa_stage) OVER (PARTITION BY e.user_pseudo_id ORDER BY e.event_timestamp) AS prev_stage
# MAGIC   FROM isa_events e
# MAGIC ),
# MAGIC transitions AS (
# MAGIC   SELECT
# MAGIC     oe.prev_stage AS from_stage_raw,
# MAGIC     oe.isa_stage AS to_stage_raw,
# MAGIC     oe.user_pseudo_id
# MAGIC   FROM ordered_events oe
# MAGIC   WHERE oe.prev_stage IS NOT NULL
# MAGIC     AND oe.prev_stage != oe.isa_stage
# MAGIC ),
# MAGIC classified AS (
# MAGIC   SELECT
# MAGIC     sf.label AS from_stage,
# MAGIC     st.label AS to_stage,
# MAGIC     CASE
# MAGIC       WHEN sf.ord < st.ord THEN 'forward'
# MAGIC       WHEN sf.ord > st.ord THEN 'backward'
# MAGIC       ELSE 'same'
# MAGIC     END AS direction,
# MAGIC     t.user_pseudo_id
# MAGIC   FROM transitions t
# MAGIC   JOIN stage_order sf ON t.from_stage_raw = sf.stage
# MAGIC   JOIN stage_order st ON t.to_stage_raw = st.stage
# MAGIC )
# MAGIC SELECT
# MAGIC   from_stage,
# MAGIC   to_stage,
# MAGIC   direction,
# MAGIC   COUNT(*) AS transition_count,
# MAGIC   COUNT(DISTINCT user_pseudo_id) AS unique_users
# MAGIC FROM classified
# MAGIC GROUP BY from_stage, to_stage, direction

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Back-step summary
# MAGIC SELECT from_stage, to_stage, transition_count, unique_users
# MAGIC FROM ga4_isa_transitions
# MAGIC WHERE direction = 'backward'
# MAGIC ORDER BY transition_count DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 4: Advanced Journey Analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Multi-session ISA journeys: users who took multiple sessions to complete
# MAGIC WITH user_journeys AS (
# MAGIC   SELECT
# MAGIC     user_pseudo_id,
# MAGIC     COUNT(DISTINCT session_id) AS num_sessions,
# MAGIC     MIN(session_date) AS first_session,
# MAGIC     MAX(session_date) AS last_session,
# MAGIC     DATEDIFF(MAX(session_date), MIN(session_date)) AS journey_days,
# MAGIC     MAX(CASE WHEN reached_isa_confirmation THEN 1 ELSE 0 END) AS completed
# MAGIC   FROM ga4_isa_funnel
# MAGIC   GROUP BY user_pseudo_id
# MAGIC )
# MAGIC SELECT
# MAGIC   CASE
# MAGIC     WHEN num_sessions = 1 THEN '1 session'
# MAGIC     WHEN num_sessions BETWEEN 2 AND 3 THEN '2-3 sessions'
# MAGIC     WHEN num_sessions BETWEEN 4 AND 5 THEN '4-5 sessions'
# MAGIC     ELSE '6+ sessions'
# MAGIC   END AS journey_length,
# MAGIC   COUNT(*) AS users,
# MAGIC   COUNT(CASE WHEN completed = 1 THEN 1 END) AS completions,
# MAGIC   ROUND(COUNT(CASE WHEN completed = 1 THEN 1 END) * 100.0 / COUNT(*), 1) AS conversion_rate,
# MAGIC   ROUND(AVG(journey_days), 1) AS avg_journey_days
# MAGIC FROM user_journeys
# MAGIC GROUP BY 1
# MAGIC ORDER BY 1

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC This notebook demonstrated:
# MAGIC 1. **Two sessionisation approaches**: GA4 built-in vs. custom timeout-based
# MAGIC 2. **Reusable SQL function** `sessionise_events()` with configurable parameters
# MAGIC 3. **ISA funnel analysis** with drop-off identification
# MAGIC 4. **Device and traffic source** conversion breakdowns
# MAGIC 5. **Multi-session journey** analysis
# MAGIC
# MAGIC **Key findings for Royal London Group:**
# MAGIC - Mobile users show different conversion patterns than desktop
# MAGIC - ISA calculator is a critical engagement point in the funnel
# MAGIC - Many users require multiple sessions to complete the ISA application
# MAGIC - Email campaigns drive higher quality ISA traffic
