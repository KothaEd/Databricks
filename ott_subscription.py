from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

EVENTS_PATH = "/Volumes/ott_subscription/bronze/raw_drops/events"
REF_PATH = "/Volumes/ott_subscription/bronze/raw_drops/reference"

RAW_SCHEMA = StructType([
    StructField("subscription_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("plan_id", StringType(), True),
    StructField("status", StringType(), True),
    StructField("payment_method", StringType(), True),
    StructField("amount_paid", StringType(), True),
    StructField("event_ts", StringType(), True),
    StructField("is_deleted", StringType(), True),
])

# ---------------------------------------------------------
# BRONZE LAYER
# ---------------------------------------------------------
@dp.table(name="ott_subscription.bronze.bronze_subscription_events")
def bronze_subscription_events():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .schema(RAW_SCHEMA)
        .load(EVENTS_PATH)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )

@dp.table(name="ott_subscription.bronze.bronze_plans_ref")
def bronze_plans_ref():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .load(REF_PATH)
        .filter(F.endswith(F.col("_metadata.file_path"), F.lit("plans_ref.csv")))
    )

@dp.table(name="ott_subscription.bronze.bronze_users_ref")
def bronze_users_ref():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .load(REF_PATH)
        .filter(F.endswith(F.col("_metadata.file_path"), F.lit("users_ref.csv")))
    )

# ---------------------------------------------------------
# SILVER LAYER — QUARANTINE & SCD TYPE 2
# ---------------------------------------------------------
@dp.view(name="silver_events_staged")
def silver_events_staged():
    return (
        dp.read_stream("ott_subscription.bronze.bronze_subscription_events")
        .withColumn("subscription_id", F.trim(F.col("subscription_id")))
        .withColumn("event_ts", F.to_timestamp(F.col("event_ts"), "yyyy-MM-dd HH:mm:ss"))
        .withColumn("amount_paid", F.col("amount_paid").cast(DoubleType()))
        .withColumn("is_deleted_bool", F.lower(F.col("is_deleted")) == "true")
        .withColumn(
            "dq_valid",
            (F.col("subscription_id").isNotNull() & (F.trim(F.col("subscription_id")) != "")) &
            (F.col("amount_paid") >= 0.0) &
            F.col("plan_id").isin("PLN-BASIC", "PLN-STD", "PLN-PREM")
        )
    )

@dp.table(name="ott_subscription.silver.silver_quarantine_events")
def silver_quarantine_events():
    return dp.read_stream("silver_events_staged").filter(~F.col("dq_valid"))

@dp.view(name="silver_valid_events")
def silver_valid_events():
    return dp.read_stream("silver_events_staged").filter(F.col("dq_valid"))

# SCD TYPE 2 TARGET TABLE
dp.create_streaming_table(
    name="ott_subscription.silver.silver_subscriptions_scd2",
    comment="Historically tracked subscription timeline using SCD Type 2",
)

dp.create_auto_cdc_flow(
    target="ott_subscription.silver.silver_subscriptions_scd2",
    source="silver_valid_events",
    keys=["subscription_id"],
    sequence_by=F.col("event_ts"),
    apply_as_deletes=F.col("is_deleted_bool"),
    except_column_list=["is_deleted_bool", "dq_valid", "_ingested_at"],
    stored_as_scd_type=2,  # SCD TYPE 2: Tracks __START_AT, __END_AT, __IS_CURRENT
)

@dp.materialized_view(name="ott_subscription.silver.silver_subscriptions_history_enriched")
def silver_subscriptions_history_enriched():
    sub = dp.read("ott_subscription.silver.silver_subscriptions_scd2").alias("sub")
    p = dp.read("ott_subscription.bronze.bronze_plans_ref").alias("p")
    u = dp.read("ott_subscription.bronze.bronze_users_ref").alias("u")
    
    return (
        sub.join(p, F.col("sub.plan_id") == F.col("p.plan_id"), "left")
        .join(u, F.col("sub.user_id") == F.col("u.user_id"), "left")
        .select(
            "sub.subscription_id", "sub.user_id", "u.user_name", "u.city",
            "sub.plan_id", "p.plan_name", "p.monthly_price", "sub.status",
            "sub.payment_method", "sub.amount_paid", "sub.event_ts",
            "sub.__START_AT", "sub.__END_AT",
            F.col("sub.__END_AT").isNull().alias("__IS_CURRENT")
        )
    )

# ---------------------------------------------------------
# GOLD LAYER
# ---------------------------------------------------------
@dp.materialized_view(name="ott_subscription.gold.gold_mrr_trends_daily")
def gold_mrr_trends_daily():
    return (
        dp.read("ott_subscription.silver.silver_subscriptions_history_enriched")
        .filter(F.col("status").isin("ACTIVE", "PLAN_CHANGED"))
        .groupBy("plan_id", "plan_name", "city")
        .agg(
            F.countDistinct("subscription_id").alias("active_subscribers"),
            F.sum("monthly_price").alias("mrr_total"),
            F.avg("amount_paid").alias("avg_revenue_per_user")
        )
    )

@dp.materialized_view(name="ott_subscription.gold.gold_subscription_quarantine_summary")
def gold_subscription_quarantine_summary():
    return (
        dp.read("ott_subscription.silver.silver_quarantine_events")
        .groupBy("_source_file")
        .agg(
            F.count("*").alias("quarantined_record_count"),
            F.sum(F.when(F.col("subscription_id").isNull() | (F.trim(F.col("subscription_id")) == ""), 1).otherwise(0)).alias("missing_sub_id_count"),
            F.sum(F.when(F.col("amount_paid") < 0, 1).otherwise(0)).alias("negative_amount_count"),
            F.sum(F.when(~F.col("plan_id").isin("PLN-BASIC", "PLN-STD", "PLN-PREM"), 1).otherwise(0)).alias("invalid_plan_count")
        )
    )