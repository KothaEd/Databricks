# ==============================================================================
# Spark Declarative Pipeline: Smart Grid & EV Charging Operations Lakehouse
# Matches Day 1 & Day 2 generators:
#   - Events:    /Volumes/ev_charging/bronze/raw_drops/events/*.csv
#   - Reference: /Volumes/ev_charging/bronze/raw_drops/reference/*.csv
# ==============================================================================

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

# Volume paths where Day 1 & Day 2 generators drop CSV files
EVENTS_PATH = "/Volumes/ev_charging/bronze/raw_drops/events"
REF_PATH = "/Volumes/ev_charging/bronze/raw_drops/reference"

# Explicit string schemas prevent schema-inference mismatches across incoming batches
SESSIONS_RAW_SCHEMA = StructType([
    StructField("session_id", StringType(), True),
    StructField("station_id", StringType(), True),
    StructField("charger_id", StringType(), True),
    StructField("tariff_id", StringType(), True),
    StructField("driver_ref", StringType(), True),
    StructField("status", StringType(), True),
    StructField("event_ts", StringType(), True),
    StructField("kwh_delivered", StringType(), True),
    StructField("session_amount", StringType(), True),
    StructField("is_deleted", StringType(), True),
])

STATIONS_RAW_SCHEMA = StructType([
    StructField("station_id", StringType(), True),
    StructField("station_name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("zone_name", StringType(), True),
    StructField("num_chargers", StringType(), True),
    StructField("max_kw", StringType(), True),
])

CHARGERS_RAW_SCHEMA = StructType([
    StructField("charger_id", StringType(), True),
    StructField("station_id", StringType(), True),
    StructField("connector_type", StringType(), True),
    StructField("max_output_kw", StringType(), True),
    StructField("installed_date", StringType(), True),
])

TARIFFS_RAW_SCHEMA = StructType([
    StructField("tariff_id", StringType(), True),
    StructField("period_type", StringType(), True),
    StructField("rate_per_kwh", StringType(), True),
    StructField("base_fee", StringType(), True),
])


# ==============================================================================
# 1. BRONZE LAYER — Incremental Streaming Ingestion from Unity Catalog Volumes
# ==============================================================================

@dp.table(
    name="ev_charging.bronze.bronze_charging_sessions",
    comment="Raw charging session CDC events incrementally ingested from Volume events folder.",
)
def bronze_charging_sessions():
    # cloudFiles (Auto Loader) tracks already-ingested files via checkpointing so
    # dropping charging_sessions_day2.csv processes only the new file incrementally.
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .schema(SESSIONS_RAW_SCHEMA)
        .load(EVENTS_PATH)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


@dp.table(
    name="ev_charging.bronze.bronze_stations_ref",
    comment="Raw charging stations reference CSV ingested from Volume reference folder.",
)
def bronze_stations_ref():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .schema(STATIONS_RAW_SCHEMA)
        .load(REF_PATH)
        .filter(F.endswith(F.col("_metadata.file_path"), F.lit("stations_ref.csv")))
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


@dp.table(
    name="ev_charging.bronze.bronze_chargers_ref",
    comment="Raw chargers hardware reference CSV ingested from Volume reference folder.",
)
def bronze_chargers_ref():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .schema(CHARGERS_RAW_SCHEMA)
        .load(REF_PATH)
        .filter(F.endswith(F.col("_metadata.file_path"), F.lit("chargers_ref.csv")))
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


@dp.table(
    name="ev_charging.bronze.bronze_tariffs_ref",
    comment="Raw tariff plans reference CSV ingested from Volume reference folder.",
)
def bronze_tariffs_ref():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .schema(TARIFFS_RAW_SCHEMA)
        .load(REF_PATH)
        .filter(F.endswith(F.col("_metadata.file_path"), F.lit("tariffs_ref.csv")))
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


# ==============================================================================
# 2. SILVER LAYER — Data Cleaning, Expectations & CDC (APPLY CHANGES)
# ==============================================================================

@dp.temporary_view (
    name="silver_charging_sessions_staged",
    comment="Type-cast and cleansed session events with data-quality expectations applied.",
)
@dp.expect_or_drop("valid_session_id", "session_id IS NOT NULL AND trim(session_id) != ''")
@dp.expect_or_drop("non_negative_kwh", "kwh_delivered >= 0")
@dp.expect_or_drop("non_negative_session_amount", "session_amount >= 0")
@dp.expect("valid_event_timestamp", "event_ts IS NOT NULL")
def silver_charging_sessions_staged():
    # Clean strings, parse event_ts, cast numeric metrics, and convert is_deleted to boolean
    return (
        dp.read_stream("ev_charging.bronze.bronze_charging_sessions")
        .withColumn("session_id", F.trim(F.col("session_id")))
        .withColumn("station_id", F.trim(F.col("station_id")))
        .withColumn("charger_id", F.trim(F.col("charger_id")))
        .withColumn("tariff_id", F.trim(F.col("tariff_id")))
        .withColumn("status", F.upper(F.trim(F.col("status"))))
        .withColumn("event_ts", F.to_timestamp(F.col("event_ts"), "yyyy-MM-dd HH:mm:ss"))
        .withColumn("kwh_delivered", F.col("kwh_delivered").cast(DoubleType()))
        .withColumn("session_amount", F.col("session_amount").cast(DoubleType()))
        .withColumn(
            "is_deleted_bool",
            F.lower(F.trim(F.col("is_deleted"))).isin("true", "1", "yes"),
        )
        .select(
            "session_id",
            "station_id",
            "charger_id",
            "tariff_id",
            "driver_ref",
            "status",
            "event_ts",
            "kwh_delivered",
            "session_amount",
            "is_deleted_bool"
        )
    )


# Declare the streaming target table that stores the latest state per session_id
dp.create_streaming_table(
    name="ev_charging.silver.silver_sessions_cdc",
    comment="Latest conformed charging session state per session_id after CDC ordering and deletes.",
)

# Apply CDC:
# - keys=["session_id"] identifies each unique charging session
# - sequence_by=F.col("event_ts") ensures out-of-order / late events (e.g., an earlier
#   CHARGING event arriving in Day 2) never overwrite a later COMPLETED/STOPPED_FAULT event
# - apply_as_deletes=F.col("is_deleted_bool") removes sessions flagged for deletion
dp.create_auto_cdc_flow(
    target="ev_charging.silver.silver_sessions_cdc",
    source="silver_charging_sessions_staged",
    keys=["session_id"],
    sequence_by=F.col("event_ts"),
    apply_as_deletes=F.col("is_deleted_bool"),
    except_column_list=["is_deleted_bool"],
    stored_as_scd_type=1,
)


@dp.table(
    name="ev_charging.silver.silver_stations",
    comment="Conformed stations dimension deduplicated by station_id.",
)
def silver_stations():
    df = (
        dp.read("ev_charging.bronze.bronze_stations_ref")
        .withColumn("num_chargers", F.col("num_chargers").cast(IntegerType()))
        .withColumn("max_kw", F.col("max_kw").cast(IntegerType()))
        .select("station_id", "station_name", "city", "zone_name", "num_chargers", "max_kw")
    )
    return df.dropDuplicates(["station_id"])


@dp.table(
    name="ev_charging.silver.silver_chargers",
    comment="Conformed chargers hardware dimension deduplicated by charger_id.",
)
def silver_chargers():
    df = (
        dp.read("ev_charging.bronze.bronze_chargers_ref")
        .withColumn("max_output_kw", F.col("max_output_kw").cast(IntegerType()))
        .withColumn("installed_date", F.to_date(F.col("installed_date"), "yyyy-MM-dd"))
        .select("charger_id", "station_id", "connector_type", "max_output_kw", "installed_date")
    )
    return df.dropDuplicates(["charger_id"])


@dp.table(
    name="ev_charging.silver.silver_tariffs",
    comment="Conformed tariff plans dimension deduplicated by tariff_id.",
)
def silver_tariffs():
    df = (
        dp.read("ev_charging.bronze.bronze_tariffs_ref")
        .withColumn("rate_per_kwh", F.col("rate_per_kwh").cast(DoubleType()))
        .withColumn("base_fee", F.col("base_fee").cast(DoubleType()))
        .select("tariff_id", "period_type", "rate_per_kwh", "base_fee")
    )
    return df.dropDuplicates(["tariff_id"])


# ==============================================================================
# 3. SILVER ENRICHED — Multi-Table Join (Sessions + Stations + Chargers + Tariffs)
# ==============================================================================

@dp.materialized_view(
    name="ev_charging.silver.silver_sessions_enriched",
    comment="Enriched charging sessions joining CDC sessions with stations, chargers, and tariffs.",
)
def silver_sessions_enriched():
    s = dp.read("ev_charging.silver.silver_sessions_cdc").alias("s")
    st = dp.read("ev_charging.silver.silver_stations").alias("st")
    ch = dp.read("ev_charging.silver.silver_chargers").alias("ch")
    tr = dp.read("ev_charging.silver.silver_tariffs").alias("tr")

    return (
        s.join(st, F.col("s.station_id") == F.col("st.station_id"), "left")
        .join(ch, F.col("s.charger_id") == F.col("ch.charger_id"), "left")
        .join(tr, F.col("s.tariff_id") == F.col("tr.tariff_id"), "left")
        .withColumn("event_date", F.to_date(F.col("s.event_ts")))
        .withColumn("is_completed", F.col("s.status") == F.lit("COMPLETED"))
        .withColumn("is_active_session", F.col("s.status").isin("STARTED", "CHARGING"))
        .withColumn("is_fault_session", F.col("s.status") == F.lit("STOPPED_FAULT"))
        # Effective rate earned per kWh delivered (safe against zero kWh)
        .withColumn(
            "effective_rate_per_kwh",
            F.when(
                F.col("s.kwh_delivered") > F.lit(0.0),
                F.round(F.col("s.session_amount") / F.col("s.kwh_delivered"), 2),
            ).otherwise(F.lit(0.0)),
        )
        .select(
            F.col("s.session_id"),
            F.col("event_date"),
            F.col("s.event_ts").alias("latest_event_ts"),
            F.col("s.driver_ref"),
            F.col("s.status"),
            "is_completed",
            "is_active_session",
            "is_fault_session",
            F.col("s.kwh_delivered"),
            F.col("s.session_amount"),
            "effective_rate_per_kwh",
            F.col("s.station_id"),
            F.col("st.station_name"),
            F.col("st.city"),
            F.col("st.zone_name"),
            F.col("st.num_chargers"),
            F.col("st.max_kw").alias("station_max_kw"),
            F.col("s.charger_id"),
            F.col("ch.connector_type"),
            F.col("ch.max_output_kw").alias("charger_max_kw"),
            F.col("s.tariff_id"),
            F.col("tr.period_type").alias("tariff_period"),
            F.col("tr.rate_per_kwh").alias("tariff_rate_per_kwh"),
        )
    )


# ==============================================================================
# 4. GOLD LAYER — Dashboard-Ready KPI & Analytical Tables
# ==============================================================================

@dp.materialized_view(
    name="ev_charging.gold.gold_charging_kpis_daily",
    comment="Daily EV charging energy (kWh), revenue, completion rate, and fault metrics by city.",
)
def gold_charging_kpis_daily():
    return (
        dp.read("ev_charging.silver.silver_sessions_enriched")
        .groupBy("event_date", "city")
        .agg(
            F.countDistinct("session_id").alias("total_sessions"),
            F.sum(F.when(F.col("is_completed"), 1).otherwise(0)).alias("completed_sessions"),
            F.sum(F.when(F.col("is_active_session"), 1).otherwise(0)).alias("active_sessions"),
            F.sum(F.when(F.col("is_fault_session"), 1).otherwise(0)).alias("fault_sessions"),
            F.round(
                100.0 * F.avg(F.when(F.col("is_completed"), 1.0).otherwise(0.0)),
                1,
            ).alias("completion_rate_pct"),
            F.round(
                100.0 * F.avg(F.when(F.col("is_fault_session"), 1.0).otherwise(0.0)),
                1,
            ).alias("fault_rate_pct"),
            F.round(F.sum("kwh_delivered"), 2).alias("total_kwh_delivered"),
            F.round(F.sum("session_amount"), 2).alias("total_revenue"),
            F.current_timestamp().alias("refreshed_at"),
        )
        .orderBy("event_date", "city")
    )


@dp.materialized_view(
    name="ev_charging.gold.gold_station_tariff_performance",
    comment="Station and tariff-period breakdown of kWh load, revenue, and fault rate.",
)
def gold_station_tariff_performance():
    return (
        dp.read("ev_charging.silver.silver_sessions_enriched")
        .groupBy("city", "zone_name", "station_id", "station_name", "tariff_period", "station_max_kw")
        .agg(
            F.countDistinct("session_id").alias("total_sessions"),
            F.sum(F.when(F.col("is_completed"), 1).otherwise(0)).alias("completed_sessions"),
            F.sum(F.when(F.col("is_fault_session"), 1).otherwise(0)).alias("fault_sessions"),
            F.round(F.sum("kwh_delivered"), 2).alias("total_kwh"),
            F.round(F.sum("session_amount"), 2).alias("total_revenue"),
            F.round(
                100.0 * F.avg(F.when(F.col("is_fault_session"), 1.0).otherwise(0.0)),
                1,
            ).alias("fault_rate_pct"),
        )
        .orderBy(F.desc("total_kwh"))
    )


@dp.materialized_view(
    name="ev_charging.gold.gold_charger_connector_utilization",
    comment="Charger-level and connector-type utilization across stations.",
)
def gold_charger_connector_utilization():
    return (
        dp.read("ev_charging.silver.silver_sessions_enriched")
        .filter(F.col("charger_id").isNotNull())
        .groupBy("charger_id", "station_name", "city", "connector_type", "charger_max_kw")
        .agg(
            F.countDistinct("session_id").alias("total_sessions"),
            F.sum(F.when(F.col("is_completed"), 1).otherwise(0)).alias("completed_sessions"),
            F.sum(F.when(F.col("is_fault_session"), 1).otherwise(0)).alias("fault_sessions"),
            F.round(F.sum("kwh_delivered"), 2).alias("kwh_delivered"),
            F.round(F.sum("session_amount"), 2).alias("revenue_generated"),
        )
        .orderBy(F.desc("kwh_delivered"))
    )