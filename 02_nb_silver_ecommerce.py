# Databricks notebook source
# MAGIC %sql
# MAGIC -- SCD1: one row per customer_id, keeping the latest record (deduplicated)
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ecommerce.silver.customers AS
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     first_name,
# MAGIC     last_name,
# MAGIC     email,
# MAGIC     city,
# MAGIC     tier,
# MAGIC     to_date(updated_at, 'dd-MM-yyyy') AS updated_at,
# MAGIC     etl_created_ts,
# MAGIC     etl_created_by,
# MAGIC     etl_source_filename
# MAGIC FROM  (SELECT customer_id,
# MAGIC     first_name,
# MAGIC     last_name,
# MAGIC     email,
# MAGIC     city,
# MAGIC     tier,
# MAGIC     to_date(updated_at, 'dd-MM-yyyy') AS updated_at,
# MAGIC     etl_created_ts,
# MAGIC     etl_created_by,
# MAGIC     etl_source_filename FROM ecommerce.bronze.customers WHERE 1 = 0);
# MAGIC
# MAGIC INSERT INTO ecommerce.silver.customers
# MAGIC SELECT customer_id,
# MAGIC     first_name,
# MAGIC     last_name,
# MAGIC     email,
# MAGIC     city,
# MAGIC     tier,
# MAGIC     to_date(updated_at, 'dd-MM-yyyy') AS updated_at,
# MAGIC     etl_created_ts,
# MAGIC     etl_created_by,
# MAGIC     etl_source_filename from (
# MAGIC     SELECT *,
# MAGIC            row_number() OVER (PARTITION BY customer_id
# MAGIC                ORDER BY to_date(updated_at, 'dd-MM-yyyy') DESC, etl_created_ts DESC
# MAGIC            ) AS rn
# MAGIC     FROM ecommerce.bronze.customers
# MAGIC ) ranked
# MAGIC WHERE rn = 1;

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# SCD1: one row per product_id, keeping the latest record (deduplicated)
latest_per_product = Window.partitionBy("product_id").orderBy(
    F.col("updated_at").desc(), F.col("etl_created_ts").desc()
)

df_products_silver = (
    spark.read.table("ecommerce.bronze.products")
    .withColumn("rn", F.row_number().over(latest_per_product))
    .where(F.col("rn") == 1)
    .select(
        "product_id",
        "product_name",
        "category",
        "unit_price",
        "updated_at",
        "etl_created_ts",
        "etl_created_by",
        "source_filename",
    )
)

df_products_silver.write.mode("append").saveAsTable("ecommerce.silver.products")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Orders: append mode, keeping only orders with order_amount > 0
# MAGIC CREATE OR REPLACE TABLE ecommerce.silver.orders AS
# MAGIC SELECT
# MAGIC     order_id,
# MAGIC     customer_id,
# MAGIC     product_id,
# MAGIC     to_date(order_date) AS order_date,
# MAGIC     order_amount,
# MAGIC     quantity,
# MAGIC     status,
# MAGIC     etl_created_ts,
# MAGIC     etl_created_by,
# MAGIC     etl_filename
# MAGIC FROM ecommerce.bronze.orders
# MAGIC WHERE order_amount > 0
# MAGIC   AND 1 = 0;
# MAGIC
# MAGIC INSERT INTO ecommerce.silver.orders
# MAGIC SELECT
# MAGIC     order_id,
# MAGIC     customer_id,
# MAGIC     product_id,
# MAGIC     to_date(order_date) AS order_date,
# MAGIC     order_amount,
# MAGIC     quantity,
# MAGIC     status,
# MAGIC     etl_created_ts,
# MAGIC     etl_created_by,
# MAGIC     etl_filename
# MAGIC FROM ecommerce.bronze.orders
# MAGIC WHERE order_amount > 0 AND STATUS <> 'INVALID';