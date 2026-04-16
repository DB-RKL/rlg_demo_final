# Databricks notebook source
# MAGIC %md
# MAGIC # Royal London Group - Synthetic GA4 Data Generator
# MAGIC
# MAGIC Generates realistic synthetic Google Analytics 4 data based on the BigQuery export schema,
# MAGIC tailored for Royal London Group's ISA (Individual Savings Account) customer journeys.
# MAGIC
# MAGIC **Schema Reference**: [GA4 BigQuery Export Schema](https://support.google.com/analytics/answer/7029846)

# COMMAND ----------

# MAGIC %pip install faker
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

import random
import uuid
import hashlib
import time
from datetime import datetime, timedelta
from faker import Faker
from pyspark.sql import functions as F
from pyspark.sql.types import *

fake = Faker("en_GB")

dbutils.widgets.text("catalog", "", "Catalog")
dbutils.widgets.text("schema", "ga4_analytics", "Schema")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

NUM_USERS = 2000
NUM_DAYS = 60
START_DATE = datetime(2026, 1, 1)
EVENTS_PER_DAY_RANGE = (3000, 6000)
BATCH_SIZE_DAYS = 10  # Write data in batches to avoid session timeouts

# Royal London Group website pages
RL_PAGES = {
    "homepage": ["/", "/home"],
    "isa_landing": ["/investments/isas", "/isas", "/investments/stocks-and-shares-isa"],
    "isa_info": ["/investments/isas/about", "/investments/isas/types", "/investments/isas/benefits"],
    "isa_calculator": ["/investments/isas/calculator", "/tools/isa-calculator"],
    "isa_apply_start": ["/investments/isas/apply", "/investments/isas/apply/start"],
    "isa_personal_details": ["/investments/isas/apply/personal-details"],
    "isa_investment_choice": ["/investments/isas/apply/investment-choice"],
    "isa_review": ["/investments/isas/apply/review"],
    "isa_submit": ["/investments/isas/apply/submit"],
    "isa_confirmation": ["/investments/isas/apply/confirmation"],
    "pensions": ["/pensions", "/pensions/workplace", "/pensions/personal"],
    "protection": ["/protection", "/protection/life-insurance", "/protection/income-protection"],
    "support": ["/support", "/support/contact-us", "/support/faq"],
    "account": ["/my-account", "/my-account/dashboard", "/my-account/portfolio"],
    "about": ["/about-us", "/about-us/our-story", "/about-us/mutual-status"],
    "withdrawal": ["/my-account/withdrawal", "/my-account/transfer-out"],
    "complaints": ["/support/complaints", "/support/complaints/form"],
    "blog": ["/blog", "/blog/isa-season", "/blog/market-outlook", "/blog/retirement-planning"],
}

ISA_FUNNEL_STAGES = [
    "homepage", "isa_landing", "isa_info", "isa_calculator",
    "isa_apply_start", "isa_personal_details", "isa_investment_choice",
    "isa_review", "isa_submit", "isa_confirmation"
]

# Drop-off probabilities at each stage (cumulative likelihood of continuing)
ISA_FUNNEL_CONTINUATION = {
    "homepage": 0.35,
    "isa_landing": 0.65,
    "isa_info": 0.55,
    "isa_calculator": 0.50,
    "isa_apply_start": 0.70,
    "isa_personal_details": 0.80,
    "isa_investment_choice": 0.75,
    "isa_review": 0.85,
    "isa_submit": 0.95,
    "isa_confirmation": 1.0,
}

GA4_EVENT_NAMES = [
    "session_start", "first_visit", "page_view", "scroll", "click",
    "view_item", "select_content", "user_engagement", "form_start",
    "form_submit", "file_download", "video_start", "video_progress",
    "video_complete", "purchase", "begin_checkout", "add_to_cart",
    "sign_up", "login", "search", "share", "select_promotion",
    "view_promotion", "view_search_results"
]

TRAFFIC_SOURCES = [
    {"source": "google", "medium": "organic", "campaign": "(not set)", "weight": 0.35},
    {"source": "google", "medium": "cpc", "campaign": "isa_season_2026", "weight": 0.15},
    {"source": "google", "medium": "cpc", "campaign": "pensions_awareness", "weight": 0.05},
    {"source": "(direct)", "medium": "(none)", "campaign": "(not set)", "weight": 0.20},
    {"source": "bing", "medium": "organic", "campaign": "(not set)", "weight": 0.05},
    {"source": "facebook", "medium": "social", "campaign": "isa_awareness", "weight": 0.05},
    {"source": "email", "medium": "email", "campaign": "isa_season_newsletter", "weight": 0.08},
    {"source": "email", "medium": "email", "campaign": "monthly_digest", "weight": 0.04},
    {"source": "moneysupermarket.com", "medium": "referral", "campaign": "(not set)", "weight": 0.02},
    {"source": "comparethemarket.com", "medium": "referral", "campaign": "(not set)", "weight": 0.01},
]

DEVICES = [
    {"category": "desktop", "os": "Windows", "os_version": "11", "browser": "Chrome", "weight": 0.35},
    {"category": "desktop", "os": "Macintosh", "os_version": "14.3", "browser": "Safari", "weight": 0.10},
    {"category": "desktop", "os": "Windows", "os_version": "11", "browser": "Edge", "weight": 0.08},
    {"category": "mobile", "os": "iOS", "os_version": "17.3", "browser": "Safari", "weight": 0.22},
    {"category": "mobile", "os": "Android", "os_version": "14", "browser": "Chrome", "weight": 0.15},
    {"category": "tablet", "os": "iOS", "os_version": "17.3", "browser": "Safari", "weight": 0.05},
    {"category": "tablet", "os": "Android", "os_version": "14", "browser": "Chrome", "weight": 0.05},
]

UK_CITIES = [
    {"city": "London", "region": "England", "weight": 0.25},
    {"city": "Edinburgh", "region": "Scotland", "weight": 0.10},
    {"city": "Manchester", "region": "England", "weight": 0.08},
    {"city": "Birmingham", "region": "England", "weight": 0.07},
    {"city": "Glasgow", "region": "Scotland", "weight": 0.06},
    {"city": "Leeds", "region": "England", "weight": 0.05},
    {"city": "Bristol", "region": "England", "weight": 0.05},
    {"city": "Liverpool", "region": "England", "weight": 0.04},
    {"city": "Newcastle upon Tyne", "region": "England", "weight": 0.04},
    {"city": "Cardiff", "region": "Wales", "weight": 0.03},
    {"city": "Belfast", "region": "Northern Ireland", "weight": 0.03},
    {"city": "Sheffield", "region": "England", "weight": 0.03},
    {"city": "Nottingham", "region": "England", "weight": 0.03},
    {"city": "Southampton", "region": "England", "weight": 0.02},
    {"city": "Aberdeen", "region": "Scotland", "weight": 0.02},
    {"city": "Other", "region": "England", "weight": 0.10},
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## User Profile Generation

# COMMAND ----------

def weighted_choice(items, weight_key="weight"):
    weights = [item[weight_key] for item in items]
    return random.choices(items, weights=weights, k=1)[0]

def generate_user_profiles(num_users):
    profiles = []
    for i in range(num_users):
        user_pseudo_id = hashlib.md5(f"rl_user_{i}_{uuid.uuid4()}".encode()).hexdigest()
        has_account = random.random() < 0.30
        user_id = f"RL-{100000 + i}" if has_account else None

        device = weighted_choice(DEVICES)
        geo = weighted_choice(UK_CITIES)
        traffic = weighted_choice(TRAFFIC_SOURCES)

        # User behavior profile
        is_isa_interested = random.random() < 0.40
        is_existing_customer = has_account and random.random() < 0.70
        churn_prone = is_existing_customer and random.random() < 0.15
        avg_sessions_per_month = random.choice([1, 1, 2, 2, 3, 3, 4, 5, 8, 12])

        first_touch = START_DATE - timedelta(days=random.randint(0, 365))

        profiles.append({
            "user_pseudo_id": user_pseudo_id,
            "user_id": user_id,
            "device": device,
            "geo": geo,
            "primary_traffic": traffic,
            "is_isa_interested": is_isa_interested,
            "is_existing_customer": is_existing_customer,
            "churn_prone": churn_prone,
            "avg_sessions_per_month": avg_sessions_per_month,
            "first_touch_timestamp": int(first_touch.timestamp() * 1_000_000),
            "language": "en-gb",
        })
    return profiles

user_profiles = generate_user_profiles(NUM_USERS)
print(f"Generated {len(user_profiles)} user profiles")
print(f"ISA interested: {sum(1 for u in user_profiles if u['is_isa_interested'])}")
print(f"Existing customers: {sum(1 for u in user_profiles if u['is_existing_customer'])}")
print(f"Churn prone: {sum(1 for u in user_profiles if u['churn_prone'])}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## GA4 Event Generation

# COMMAND ----------

def make_event_param(key, string_value=None, int_value=None, float_value=None):
    return {
        "key": key,
        "value": {
            "string_value": string_value,
            "int_value": int_value,
            "float_value": float_value,
            "double_value": None,
        }
    }

BACK_STEP_PROB = {
    "isa_info": 0.08,
    "isa_calculator": 0.12,
    "isa_apply_start": 0.06,
    "isa_personal_details": 0.15,
    "isa_investment_choice": 0.12,
    "isa_review": 0.10,
    "isa_submit": 0.05,
}

def _emit_stage_event(user, stage, ts, session_id, prev_page):
    page = random.choice(RL_PAGES[stage])
    event = create_event(
        user, "page_view", ts, session_id,
        extra_params=[
            make_event_param("page_location", string_value=f"https://www.royallondon.com{page}"),
            make_event_param("page_title", string_value=f"Royal London - {stage.replace('_', ' ').title()}"),
            make_event_param("page_referrer", string_value="https://www.royallondon.com" + prev_page),
            make_event_param("engagement_time_msec", int_value=random.randint(3000, 120000)),
            make_event_param("isa_funnel_stage", string_value=stage),
        ]
    )
    event["_page"] = page
    return event

def generate_isa_journey_events(user, session_id, base_timestamp):
    """Generate events for an ISA funnel journey with possible back-steps."""
    events = []
    ts = base_timestamp

    i = 0
    while i < len(ISA_FUNNEL_STAGES):
        stage = ISA_FUNNEL_STAGES[i]
        prev_page = events[-1]["_page"] if events else "/"

        ts += random.randint(2_000_000, 30_000_000)
        events.append(_emit_stage_event(user, stage, ts, session_id, prev_page))

        if random.random() < 0.7:
            ts += random.randint(1_000_000, 5_000_000)
            page = events[-1]["_page"]
            events.append(create_event(
                user, "scroll", ts, session_id,
                extra_params=[
                    make_event_param("percent_scrolled", int_value=random.choice([25, 50, 75, 90, 100])),
                    make_event_param("page_location", string_value=f"https://www.royallondon.com{page}"),
                ]
            ))
            events[-1]["_page"] = page

        if stage in ["isa_apply_start", "isa_personal_details", "isa_investment_choice", "isa_review"]:
            page = events[-1]["_page"]
            ts += random.randint(5_000_000, 60_000_000)
            events.append(create_event(
                user, "form_start", ts, session_id,
                extra_params=[
                    make_event_param("form_id", string_value=f"isa_application_{stage}"),
                    make_event_param("form_name", string_value=stage.replace("_", " ").title()),
                ]
            ))
            events[-1]["_page"] = page

            ts += random.randint(30_000_000, 180_000_000)
            events.append(create_event(
                user, "form_submit", ts, session_id,
                extra_params=[
                    make_event_param("form_id", string_value=f"isa_application_{stage}"),
                    make_event_param("form_name", string_value=stage.replace("_", " ").title()),
                    make_event_param("form_submit_success", string_value="true"),
                ]
            ))
            events[-1]["_page"] = page

        if random.random() > ISA_FUNNEL_CONTINUATION[stage]:
            break

        back_prob = BACK_STEP_PROB.get(stage, 0)
        if i >= 2 and random.random() < back_prob:
            steps_back = random.choices([1, 2, 3], weights=[0.6, 0.3, 0.1])[0]
            back_idx = max(0, i - steps_back)
            back_stage = ISA_FUNNEL_STAGES[back_idx]

            ts += random.randint(2_000_000, 15_000_000)
            events.append(_emit_stage_event(user, back_stage, ts, session_id, events[-1]["_page"]))
            i = back_idx + 1
            continue

        i += 1

    return events

def generate_browsing_events(user, session_id, base_timestamp, num_pages):
    """Generate generic browsing events."""
    events = []
    ts = base_timestamp

    # Pick a mix of pages based on user profile
    if user["is_existing_customer"]:
        page_pool = ["account", "support", "pensions", "protection", "homepage"]
        if user["churn_prone"]:
            page_pool.extend(["withdrawal", "complaints", "support"])
    else:
        page_pool = ["homepage", "about", "blog", "pensions", "protection"]

    if user["is_isa_interested"]:
        page_pool.extend(["isa_landing", "isa_info", "isa_calculator"])

    for _ in range(num_pages):
        page_type = random.choice(page_pool)
        pages = RL_PAGES[page_type]
        page = random.choice(pages)

        ts += random.randint(2_000_000, 45_000_000)
        events.append(create_event(
            user, "page_view", ts, session_id,
            extra_params=[
                make_event_param("page_location", string_value=f"https://www.royallondon.com{page}"),
                make_event_param("page_title", string_value=f"Royal London - {page_type.replace('_', ' ').title()}"),
                make_event_param("engagement_time_msec", int_value=random.randint(2000, 90000)),
            ]
        ))
        events[-1]["_page"] = page

        # Random engagement events
        if random.random() < 0.4:
            ts += random.randint(500_000, 3_000_000)
            events.append(create_event(
                user, "scroll", ts, session_id,
                extra_params=[
                    make_event_param("percent_scrolled", int_value=random.choice([25, 50, 75, 90, 100])),
                ]
            ))
            events[-1]["_page"] = page

        if random.random() < 0.2:
            ts += random.randint(500_000, 2_000_000)
            events.append(create_event(
                user, "click", ts, session_id,
                extra_params=[
                    make_event_param("link_url", string_value=f"https://www.royallondon.com{random.choice(pages)}"),
                    make_event_param("outbound", string_value="false"),
                ]
            ))
            events[-1]["_page"] = page

    return events

def create_event(user, event_name, timestamp, session_id, extra_params=None):
    """Create a single GA4 event record."""
    device = user["device"]
    geo = user["geo"]
    traffic = user["primary_traffic"]

    base_params = [
        make_event_param("ga_session_id", int_value=int(hashlib.md5(session_id.encode()).hexdigest()[:8], 16)),
        make_event_param("ga_session_number", int_value=random.randint(1, 50)),
        make_event_param("session_engaged", string_value="1"),
    ]

    if extra_params:
        base_params.extend(extra_params)

    event_date = datetime.fromtimestamp(timestamp / 1_000_000).strftime("%Y%m%d")

    user_properties = [
        {
            "key": "customer_type",
            "value": {
                "string_value": "existing" if user["is_existing_customer"] else "prospect",
                "int_value": None,
                "float_value": None,
                "double_value": None,
                "set_timestamp_micros": user["first_touch_timestamp"],
            }
        },
    ]
    if user["user_id"]:
        user_properties.append({
            "key": "account_tier",
            "value": {
                "string_value": random.choice(["standard", "premium", "vip"]),
                "int_value": None,
                "float_value": None,
                "double_value": None,
                "set_timestamp_micros": user["first_touch_timestamp"],
            }
        })

    return {
        "event_date": event_date,
        "event_timestamp": timestamp,
        "event_name": event_name,
        "event_params": base_params,
        "event_previous_timestamp": timestamp - random.randint(1_000_000, 600_000_000),
        "event_value_in_usd": None,
        "event_bundle_sequence_id": random.randint(1, 100),
        "event_server_timestamp_offset": random.randint(0, 5000),
        "user_id": user["user_id"],
        "user_pseudo_id": user["user_pseudo_id"],
        "privacy_info": {
            "analytics_storage": "Yes",
            "ads_storage": random.choice(["Yes", "No"]),
            "uses_transient_token": "No",
        },
        "user_properties": user_properties,
        "user_first_touch_timestamp": user["first_touch_timestamp"],
        "user_ltv": {
            "revenue": round(random.uniform(0, 500), 2) if user["is_existing_customer"] else 0.0,
            "currency": "GBP",
        },
        "device": {
            "category": device["category"],
            "mobile_brand_name": "Apple" if "iOS" in device["os"] else ("Samsung" if "Android" in device["os"] else None),
            "mobile_model_name": None,
            "mobile_marketing_name": None,
            "mobile_os_hardware_model": None,
            "operating_system": device["os"],
            "operating_system_version": device["os_version"],
            "vendor_id": None,
            "advertising_id": None,
            "language": user["language"],
            "is_limited_ad_tracking": "No",
            "time_zone_offset_seconds": 0,
            "browser": device["browser"],
            "browser_version": f"{random.randint(100, 130)}.0.{random.randint(0, 9999)}.{random.randint(0, 999)}",
            "web_info": {
                "browser": device["browser"],
                "browser_version": f"{random.randint(100, 130)}.0",
                "hostname": "www.royallondon.com",
            }
        },
        "geo": {
            "city": geo["city"],
            "country": "United Kingdom",
            "continent": "Europe",
            "region": geo["region"],
            "sub_continent": "Northern Europe",
            "metro": "(not set)",
        },
        "app_info": None,
        "traffic_source": {
            "name": traffic["campaign"],
            "medium": traffic["medium"],
            "source": traffic["source"],
        },
        "stream_id": "4521876321",
        "platform": "web",
        "collected_traffic_source": {
            "manual_campaign_id": None,
            "manual_campaign_name": traffic["campaign"] if traffic["campaign"] != "(not set)" else None,
            "manual_source": traffic["source"],
            "manual_medium": traffic["medium"],
            "manual_term": None,
            "manual_content": None,
            "gclid": str(uuid.uuid4())[:20] if traffic["medium"] == "cpc" else None,
            "dclid": None,
            "srsltid": None,
        },
        "is_active_user": True,
        "_page": "/",
    }

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate All Events

# COMMAND ----------

def generate_day_events(day_offset, user_profiles):
    """Generate all events for a single day."""
    current_date = START_DATE + timedelta(days=day_offset)
    day_timestamp_base = int(current_date.timestamp() * 1_000_000)

    month = current_date.month
    seasonal_multiplier = 1.0
    if month == 3:
        seasonal_multiplier = 1.8
    elif month == 2:
        seasonal_multiplier = 1.3
    elif month == 1:
        seasonal_multiplier = 1.1

    if current_date.weekday() >= 5:
        seasonal_multiplier *= 0.7

    target_events = int(random.randint(*EVENTS_PER_DAY_RANGE) * seasonal_multiplier)
    num_sessions = target_events // random.randint(8, 15)
    session_users = random.choices(user_profiles, k=num_sessions)

    day_events = []
    for user in session_users:
        session_id = str(uuid.uuid4())
        session_start = day_timestamp_base + random.randint(0, 86_400_000_000)

        day_events.append(create_event(user, "session_start", session_start, session_id))

        if random.random() < 0.15:
            day_events.append(create_event(user, "first_visit", session_start + 100_000, session_id))

        if user["is_isa_interested"] and random.random() < 0.25:
            day_events.extend(generate_isa_journey_events(user, session_id, session_start))
        else:
            num_pages = random.choices([1, 2, 3, 4, 5, 7, 10],
                                       weights=[0.15, 0.25, 0.20, 0.15, 0.10, 0.08, 0.07])[0]
            day_events.extend(generate_browsing_events(user, session_id, session_start, num_pages))

        if day_events:
            last_ts = max(e["event_timestamp"] for e in day_events[-5:])
            day_events.append(create_event(
                user, "user_engagement", last_ts + random.randint(100_000, 1_000_000), session_id,
                extra_params=[
                    make_event_param("engagement_time_msec", int_value=random.randint(5000, 300000)),
                ]
            ))

    # Remove internal tracking field
    for e in day_events:
        e.pop("_page", None)

    return day_events

# Define explicit schema to avoid inference issues with None values
ga4_schema = StructType([
    StructField("event_date", StringType()),
    StructField("event_timestamp", LongType()),
    StructField("event_name", StringType()),
    StructField("event_params", ArrayType(StructType([
        StructField("key", StringType()),
        StructField("value", StructType([
            StructField("string_value", StringType()),
            StructField("int_value", LongType()),
            StructField("float_value", DoubleType()),
            StructField("double_value", DoubleType()),
        ]))
    ]))),
    StructField("event_previous_timestamp", LongType()),
    StructField("event_value_in_usd", DoubleType()),
    StructField("event_bundle_sequence_id", LongType()),
    StructField("event_server_timestamp_offset", LongType()),
    StructField("user_id", StringType()),
    StructField("user_pseudo_id", StringType()),
    StructField("privacy_info", StructType([
        StructField("analytics_storage", StringType()),
        StructField("ads_storage", StringType()),
        StructField("uses_transient_token", StringType()),
    ])),
    StructField("user_properties", ArrayType(StructType([
        StructField("key", StringType()),
        StructField("value", StructType([
            StructField("string_value", StringType()),
            StructField("int_value", LongType()),
            StructField("float_value", DoubleType()),
            StructField("double_value", DoubleType()),
            StructField("set_timestamp_micros", LongType()),
        ]))
    ]))),
    StructField("user_first_touch_timestamp", LongType()),
    StructField("user_ltv", StructType([
        StructField("revenue", DoubleType()),
        StructField("currency", StringType()),
    ])),
    StructField("device", StructType([
        StructField("category", StringType()),
        StructField("mobile_brand_name", StringType()),
        StructField("mobile_model_name", StringType()),
        StructField("mobile_marketing_name", StringType()),
        StructField("mobile_os_hardware_model", StringType()),
        StructField("operating_system", StringType()),
        StructField("operating_system_version", StringType()),
        StructField("vendor_id", StringType()),
        StructField("advertising_id", StringType()),
        StructField("language", StringType()),
        StructField("is_limited_ad_tracking", StringType()),
        StructField("time_zone_offset_seconds", LongType()),
        StructField("browser", StringType()),
        StructField("browser_version", StringType()),
        StructField("web_info", StructType([
            StructField("browser", StringType()),
            StructField("browser_version", StringType()),
            StructField("hostname", StringType()),
        ])),
    ])),
    StructField("geo", StructType([
        StructField("city", StringType()),
        StructField("country", StringType()),
        StructField("continent", StringType()),
        StructField("region", StringType()),
        StructField("sub_continent", StringType()),
        StructField("metro", StringType()),
    ])),
    StructField("app_info", StructType([
        StructField("id", StringType()),
        StructField("version", StringType()),
        StructField("install_store", StringType()),
        StructField("firebase_app_id", StringType()),
        StructField("install_source", StringType()),
    ])),
    StructField("traffic_source", StructType([
        StructField("name", StringType()),
        StructField("medium", StringType()),
        StructField("source", StringType()),
    ])),
    StructField("stream_id", StringType()),
    StructField("platform", StringType()),
    StructField("collected_traffic_source", StructType([
        StructField("manual_campaign_id", StringType()),
        StructField("manual_campaign_name", StringType()),
        StructField("manual_source", StringType()),
        StructField("manual_medium", StringType()),
        StructField("manual_term", StringType()),
        StructField("manual_content", StringType()),
        StructField("gclid", StringType()),
        StructField("dclid", StringType()),
        StructField("srsltid", StringType()),
    ])),
    StructField("is_active_user", BooleanType()),
])

# Drop existing table to avoid schema merge conflicts, then write in batches
spark.sql("DROP TABLE IF EXISTS ga4_events_raw")
total_written = 0
first_batch = True

for batch_start in range(0, NUM_DAYS, BATCH_SIZE_DAYS):
    batch_end = min(batch_start + BATCH_SIZE_DAYS, NUM_DAYS)
    batch_events = []

    for day_offset in range(batch_start, batch_end):
        batch_events.extend(generate_day_events(day_offset, user_profiles))

    events_df = spark.createDataFrame(batch_events, schema=ga4_schema)
    write_mode = "overwrite" if first_batch else "append"
    events_df.write.mode(write_mode).saveAsTable("ga4_events_raw")
    total_written += len(batch_events)
    first_batch = False
    print(f"Batch days {batch_start+1}-{batch_end}: wrote {len(batch_events)} events (total: {total_written})")

print(f"\nTotal events written: {total_written}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Events

# COMMAND ----------

events_count = spark.table("ga4_events_raw").count()
print(f"Total events in table: {events_count:,}")
display(spark.table("ga4_events_raw").groupBy("event_name").count().orderBy(F.desc("count")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Call Center Transcripts

# COMMAND ----------

CALL_TOPICS = [
    "isa_query", "account_access", "withdrawal_request", "performance_query",
    "fee_complaint", "transfer_in", "transfer_out", "address_change",
    "beneficiary_update", "tax_query", "general_enquiry", "complaint",
    "pension_query", "protection_claim"
]

CALL_SUMMARIES = {
    "isa_query": [
        "Customer enquired about ISA allowance remaining for current tax year.",
        "Customer asked about transferring an existing ISA from another provider.",
        "Customer wanted clarification on Stocks and Shares ISA fees.",
    ],
    "withdrawal_request": [
        "Customer requested partial withdrawal from ISA. Processed successfully.",
        "Customer enquired about withdrawal timelines and tax implications.",
        "Customer wanted to close ISA and transfer funds to bank account.",
    ],
    "fee_complaint": [
        "Customer unhappy with management fees. Explained fee structure. Customer remains dissatisfied.",
        "Customer compared fees with competitor Vanguard. Offered fee review.",
        "Customer complained about unexpected charges. Identified and resolved billing error.",
    ],
    "transfer_out": [
        "Customer initiated transfer to Hargreaves Lansdown. Retention attempted but declined.",
        "Customer moving ISA to Vanguard citing lower fees. Escalated to retention team.",
        "Customer transferring pension to another provider. Processed transfer request.",
    ],
    "complaint": [
        "Customer complained about website performance during ISA application.",
        "Customer dissatisfied with investment performance. Explained market conditions.",
        "Customer reported difficulty accessing online account. Reset credentials.",
    ],
    "general_enquiry": [
        "Customer asked about new investment options available.",
        "Customer enquired about Royal London's mutual status benefits.",
        "Customer asked about sustainable investment options.",
    ],
}

def generate_call_transcripts(user_profiles, num_days):
    transcripts = []
    existing_customers = [u for u in user_profiles if u["is_existing_customer"]]

    for day_offset in range(num_days):
        current_date = START_DATE + timedelta(days=day_offset)
        if current_date.weekday() >= 5:
            continue  # No calls on weekends

        num_calls = random.randint(20, 60)
        callers = random.choices(existing_customers, k=num_calls)

        for user in callers:
            call_type = random.choice(CALL_TOPICS)
            is_churn_related = call_type in ["transfer_out", "withdrawal_request", "fee_complaint", "complaint"]

            summaries = CALL_SUMMARIES.get(call_type, CALL_SUMMARIES["general_enquiry"])

            sentiment = round(random.uniform(-1, 1), 2)
            if is_churn_related:
                sentiment = round(random.uniform(-1, 0.2), 2)

            transcripts.append({
                "call_id": str(uuid.uuid4()),
                "user_id": user["user_id"],
                "call_timestamp": datetime(
                    current_date.year, current_date.month, current_date.day,
                    random.randint(8, 17), random.randint(0, 59), random.randint(0, 59)
                ),
                "call_duration_seconds": random.randint(120, 1200),
                "agent_id": f"AGENT-{random.randint(100, 150)}",
                "call_type": call_type,
                "summary": random.choice(summaries),
                "sentiment_score": sentiment,
                "topics": [call_type] + (["churn_risk"] if is_churn_related else []),
                "resolution_status": random.choice(["resolved", "escalated", "pending"]),
                "is_complaint": call_type == "complaint" or (call_type == "fee_complaint"),
                "mentions_leaving": call_type == "transfer_out" or (is_churn_related and random.random() < 0.3),
                "mentions_competitor": call_type == "transfer_out" or random.random() < 0.1,
            })

    return transcripts

transcripts = generate_call_transcripts(user_profiles, NUM_DAYS)
transcripts_df = spark.createDataFrame(transcripts)
spark.sql("DROP TABLE IF EXISTS call_center_transcripts")
transcripts_df.write.mode("overwrite").saveAsTable("call_center_transcripts")

print(f"Wrote {transcripts_df.count()} call center transcripts")
display(transcripts_df.groupBy("call_type").count().orderBy(F.desc("count")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Quality Summary

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'ga4_events_raw' AS table_name, COUNT(*) AS row_count FROM ga4_events_raw
# MAGIC UNION ALL
# MAGIC SELECT 'call_center_transcripts', COUNT(*) FROM call_center_transcripts

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Event distribution by date
# MAGIC SELECT event_date, COUNT(*) as events, COUNT(DISTINCT user_pseudo_id) as unique_users
# MAGIC FROM ga4_events_raw
# MAGIC GROUP BY event_date
# MAGIC ORDER BY event_date

# COMMAND ----------

print("Synthetic data generation complete!")
print(f"  - GA4 Events: {spark.table('ga4_events_raw').count():,}")
print(f"  - Call Center Transcripts: {spark.table('call_center_transcripts').count():,}")
print(f"  - Date Range: {START_DATE.strftime('%Y-%m-%d')} to {(START_DATE + timedelta(days=NUM_DAYS)).strftime('%Y-%m-%d')}")
print(f"  - Unique Users: {NUM_USERS:,}")
