# ==============================================================================
# Spark Declarative Pipeline: Delivery Operations Lakehouse (Bronze -> Silver -> Gold)
# Matches the two generator scripts:
#   - Events:    /Volumes/delivery/bronze/raw_drops/events/*.csv
#   - Reference: /Volumes/delivery/bronze/raw_drops/reference/*.csv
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
    TimestampType,
)

# Paths produced by your Initial & Incremental data generator scripts
EVENTS_PATH = "/Volumes/delivery/bronze/raw_drops/events"
REF_PATH = "/Volumes/delivery/bronze/raw_drops/reference"

# Explicit schemas keep CSV ingestion deterministic and avoid schema-inference surprises
EVENTS_RAW_SCHEMA = StructType([
    StructField("delivery_id", StringType(), True),
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("merchant_id", StringType(), True),
    StructField("rider_id", StringType(), True),
    StructField("zone_id", StringType(), True),
    StructField("status", StringType(), True),
    StructField("event_ts", StringType(), True),
    StructField("order_amount", StringType(), True),
    StructField("delivery_fee", StringType(), True),
    StructField("is_deleted", StringType(), True),
])

RIDERS_RAW_SCHEMA = StructType([
    StructField("rider_id", StringType(), True),
    StructField("rider_name", StringType(), True),
    StructField("vehicle_type", StringType(), True),
    StructField("zone_id", StringType(), True),
    StructField("rating", StringType(), True),
    StructField("active_flag", StringType(), True),
])

MERCHANTS_RAW_SCHEMA = StructType([
    StructField("merchant_id", StringType(), True),
    StructField("merchant_name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("cuisine_or_category", StringType(), True),
    StructField("avg_prep_mins", StringType(), True),
])

ZONES_RAW_SCHEMA = StructType([
    StructField("zone_id", StringType(), True),
    StructField("zone_name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("target_delivery_mins", StringType(), True),
    StructField("base_payout", StringType(), True),
])


# ==============================================================================
# 1. BRONZE LAYER — Incremental Streaming Ingestion from Volume
# ==============================================================================

@dp.table(
    name="bronze_delivery_events",
    comment="Raw delivery CDC events incrementally ingested from Volume events folder.",
)
def bronze_delivery_events():
    # cloudFiles (Auto Loader) tracks processed files in pipeline checkpointing so
    # each new file drop (e.g., delivery_events_002.csv) is read incrementally once.
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .schema(EVENTS_RAW_SCHEMA)
        .load(EVENTS_PATH)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


@dp.table(
    name="bronze_riders_ref",
    comment="Raw riders reference CSV ingested incrementally from Volume reference folder.",
)
def bronze_riders_ref():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .schema(RIDERS_RAW_SCHEMA)
        .load(REF_PATH)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .filter(F.endswith(F.col("_metadata.file_path"), F.lit("riders_ref.csv")))
        .withColumn("_ingested_at", F.current_timestamp())
    )


@dp.table(
    name="bronze_merchants_ref",
    comment="Raw merchants reference CSV ingested incrementally from Volume reference folder.",
)
def bronze_merchants_ref():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .schema(MERCHANTS_RAW_SCHEMA)
        .load(REF_PATH)
        .filter(F.endswith(F.col("_metadata.file_path"), F.lit("merchants_ref.csv")))
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


@dp.table(
    name="bronze_zones_ref",
    comment="Raw zones reference CSV ingested incrementally from Volume reference folder.",
)
def bronze_zones_ref():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .schema(ZONES_RAW_SCHEMA)
        .load(REF_PATH)
        .filter(F.endswith(F.col("_metadata.file_path"), F.lit("zones_ref.csv")))
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


# ==============================================================================
# 2. SILVER LAYER — Data Cleaning, Expectations & CDC (APPLY CHANGES)
# ==============================================================================

@dp.view(
    name="silver_delivery_events_staged",
    comment="Cleansed and type-cast CDC events with data-quality expectations applied.",
)
@dp.expect_or_drop("valid_delivery_id", "delivery_id IS NOT NULL AND trim(delivery_id) != ''")
@dp.expect_or_drop("non_negative_order_amount", "order_amount >= 0")
@dp.expect_or_drop("non_negative_delivery_fee", "delivery_fee >= 0")
@dp.expect("valid_event_timestamp", "event_ts IS NOT NULL")
def silver_delivery_events_staged():
    # Cast strings to proper types and parse is_deleted boolean so CDC can process
    # inserts, updates (including out-of-order late events), and deletes cleanly.
    return (
        dp.read_stream("bronze_delivery_events")
        .withColumn("delivery_id", F.trim(F.col("delivery_id")))
        .withColumn("order_id", F.trim(F.col("order_id")))
        .withColumn("status", F.upper(F.trim(F.col("status"))))
        .withColumn("event_ts", F.to_timestamp(F.col("event_ts"), "yyyy-MM-dd HH:mm:ss"))
        .withColumn("order_amount", F.col("order_amount").cast(DoubleType()))
        .withColumn("delivery_fee", F.col("delivery_fee").cast(DoubleType()))
        .withColumn(
            "is_deleted_bool",
            F.lower(F.trim(F.col("is_deleted"))).isin("true", "1", "yes"),
        )
        .select(
            "delivery_id",
            "order_id",
            "customer_id",
            "merchant_id",
            "rider_id",
            "zone_id",
            "status",
            "event_ts",
            "order_amount",
            "delivery_fee",
            "is_deleted_bool",
            "_ingested_at",
        )
    )


# Create the target streaming table that holds the latest conformed state per delivery_id
dp.create_streaming_table(
    name="silver_deliveries_cdc",
    comment="Latest state per delivery_id after CDC ordering by event_ts and delete handling.",
)

# Apply Change Data Capture (CDC):
# - keys: ["delivery_id"] identifies each unique delivery record
# - sequence_by: F.col("event_ts") ensures a late-arriving older event (e.g., PICKED_UP
#   10 mins earlier) does NOT overwrite a newer DELIVERED/CANCELLED state
# - apply_as_deletes: removes rows where is_deleted_bool is TRUE
dp.create_auto_cdc_flow(
    target="silver_deliveries_cdc",
    source="silver_delivery_events_staged",
    keys=["delivery_id"],
    sequence_by=F.col("event_ts"),
    apply_as_deletes=F.col("is_deleted_bool"),
    except_column_list=["is_deleted_bool", "_ingested_at"],
    stored_as_scd_type=1,
)


@dp.table(
    name="silver_riders",
    comment="Conformed riders dimension deduplicated by rider_id.",
)
def silver_riders():
    df = (
        dp.read("bronze_riders_ref")
        .withColumn("rating", F.col("rating").cast(DoubleType()))
        .withColumn("is_active_rider", F.upper(F.trim(F.col("active_flag"))) == F.lit("Y"))
        .select("rider_id", "rider_name", "vehicle_type", "zone_id", "rating", "is_active_rider")
    )
    return df.dropDuplicates(["rider_id"])


@dp.table(
    name="silver_merchants",
    comment="Conformed merchants dimension with numeric prep SLA.",
)
def silver_merchants():
    df = (
        dp.read("bronze_merchants_ref")
        .withColumn("avg_prep_mins", F.col("avg_prep_mins").cast(IntegerType()))
        .select("merchant_id", "merchant_name", "city", "cuisine_or_category", "avg_prep_mins")
    )
    return df.dropDuplicates(["merchant_id"])


@dp.table(
    name="silver_zones",
    comment="Conformed delivery zones dimension with target SLA and base payout.",
)
def silver_zones():
    df = (
        dp.read("bronze_zones_ref")
        .withColumn("target_delivery_mins", F.col("target_delivery_mins").cast(IntegerType()))
        .withColumn("base_payout", F.col("base_payout").cast(DoubleType()))
        .select("zone_id", "zone_name", "city", "target_delivery_mins", "base_payout")
    )
    return df.dropDuplicates(["zone_id"])


# ==============================================================================
# 3. SILVER ENRICHED — Multi-Table Join (Deliveries + Riders + Merchants + Zones)
# ==============================================================================

@dp.materialized_view(
    name="silver_deliveries_enriched",
    comment="Enriched delivery table joining CDC deliveries with riders, merchants, and zones.",
)
def silver_deliveries_enriched():
    # Read current state of CDC deliveries and join three dimension tables
    d = dp.read("silver_deliveries_cdc").alias("d")
    r = dp.read("silver_riders").alias("r")
    m = dp.read("silver_merchants").alias("m")
    z = dp.read("silver_zones").alias("z")

    return (
        d.join(r, F.col("d.rider_id") == F.col("r.rider_id"), "left")
        .join(m, F.col("d.merchant_id") == F.col("m.merchant_id"), "left")
        .join(z, F.col("d.zone_id") == F.col("z.zone_id"), "left")
        .withColumn("event_date", F.to_date(F.col("d.event_ts")))
        .withColumn(
            "is_completed",
            F.col("d.status") == F.lit("DELIVERED"),
        )
        .withColumn(
            "is_in_flight",
            F.col("d.status").isin("CREATED", "PICKED_UP", "OUT_FOR_DELIVERY"),
        )
        # Estimate elapsed minutes from merchant prep + rider rating adjustment when delivered
        # (replace with actual pickup/delivery timestamps if your event feed includes both)
        .withColumn(
            "estimated_total_mins",
            F.when(
                F.col("d.status") == F.lit("DELIVERED"),
                F.coalesce(F.col("m.avg_prep_mins"), F.lit(15))
                + F.coalesce(F.col("z.target_delivery_mins"), F.lit(40))
                - F.lit(10),
            ).cast(DoubleType()),
        )
        .withColumn(
            "on_time_flag",
            F.when(
                F.col("d.status") == F.lit("DELIVERED"),
                F.col("estimated_total_mins") <= F.coalesce(F.col("z.target_delivery_mins"), F.lit(45)),
            ).cast(BooleanType()),
        )
        .select(
            F.col("d.delivery_id"),
            F.col("d.order_id"),
            F.col("d.customer_id"),
            F.col("event_date"),
            F.col("d.event_ts").alias("latest_event_ts"),
            F.col("d.status"),
            "is_completed",
            "is_in_flight",
            F.col("d.order_amount"),
            F.col("d.delivery_fee"),
            "estimated_total_mins",
            "on_time_flag",
            F.col("d.merchant_id"),
            F.col("m.merchant_name"),
            F.coalesce(F.col("z.city"), F.col("m.city")).alias("city"),
            F.col("m.cuisine_or_category"),
            F.col("m.avg_prep_mins"),
            F.col("d.zone_id"),
            F.col("z.zone_name"),
            F.col("z.target_delivery_mins"),
            F.col("d.rider_id"),
            F.col("r.rider_name"),
            F.col("r.vehicle_type"),
            F.col("r.rating").alias("rider_rating"),
        )
    )


# ==============================================================================
# 4. GOLD LAYER — Dashboard-Ready KPI & Analytical Tables
# ==============================================================================

@dp.materialized_view(
    name="gold_delivery_kpis_daily",
    comment="Daily delivery operations & revenue KPIs for AI/BI Dashboard trend and scorecards.",
)
def gold_delivery_kpis_daily():
    return (
        dp.read("silver_deliveries_enriched")
        .groupBy("event_date", "city")
        .agg(
            F.countDistinct("delivery_id").alias("total_deliveries"),
            F.sum(F.when(F.col("is_completed"), 1).otherwise(0)).alias("delivered_count"),
            F.sum(F.when(F.col("is_in_flight"), 1).otherwise(0)).alias("active_in_flight_count"),
            F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("cancelled_count"),
            F.round(
                100.0 * F.avg(F.when(F.col("is_completed"), F.when(F.col("on_time_flag"), 1.0).otherwise(0.0))),
                1,
            ).alias("on_time_rate_pct"),
            F.round(F.sum("order_amount"), 2).alias("gross_order_value"),
            F.round(F.sum("delivery_fee"), 2).alias("total_delivery_fees"),
            F.current_timestamp().alias("refreshed_at"),
        )
        .orderBy("event_date", "city")
    )


@dp.materialized_view(
    name="gold_zone_merchant_performance",
    comment="Zone and merchant performance table comparing actual vs. target SLA and revenue.",
)
def gold_zone_merchant_performance():
    return (
        dp.read("silver_deliveries_enriched")
        .groupBy("city", "zone_id", "zone_name", "merchant_id", "merchant_name", "target_delivery_mins")
        .agg(
            F.countDistinct("delivery_id").alias("total_deliveries"),
            F.sum(F.when(F.col("is_completed"), 1).otherwise(0)).alias("delivered_orders"),
            F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("cancelled_orders"),
            F.round(F.avg("estimated_total_mins"), 1).alias("avg_delivery_mins"),
            F.round(
                100.0 * F.avg(F.when(F.col("is_completed"), F.when(F.col("on_time_flag"), 1.0).otherwise(0.0))),
                1,
            ).alias("on_time_pct"),
            F.round(F.sum("order_amount"), 2).alias("total_order_amount"),
            F.round(F.sum("delivery_fee"), 2).alias("total_delivery_fees"),
        )
        .orderBy(F.desc("total_deliveries"))
    )


@dp.materialized_view(
    name="gold_rider_utilization",
    comment="Rider-level delivery counts, vehicle mix, ratings, and payout totals.",
)
def gold_rider_utilization():
    return (
        dp.read("silver_deliveries_enriched")
        .filter(F.col("rider_id").isNotNull())
        .groupBy("rider_id", "rider_name", "vehicle_type", "zone_name", "rider_rating")
        .agg(
            F.countDistinct("delivery_id").alias("assigned_deliveries"),
            F.sum(F.when(F.col("is_completed"), 1).otherwise(0)).alias("completed_deliveries"),
            F.round(F.sum("delivery_fee"), 2).alias("rider_fees_earned"),
        )
        .orderBy(F.desc("completed_deliveries"))
    )