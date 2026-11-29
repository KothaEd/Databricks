# Databricks notebook source
# MAGIC %sql
# MAGIC -- Enriched, deduplicated order facts (1 row per order_id)
# MAGIC CREATE OR REPLACE TABLE ecommerce.gold.order_facts AS
# MAGIC SELECT
# MAGIC     o.order_id,
# MAGIC     o.order_date,
# MAGIC     o.status,
# MAGIC     c.customer_id,
# MAGIC     concat(c.first_name, ' ', c.last_name) AS customer_name,
# MAGIC     c.city,
# MAGIC     c.tier,
# MAGIC     p.product_id,
# MAGIC     p.product_name,
# MAGIC     p.category,
# MAGIC     o.quantity,
# MAGIC     p.unit_price,
# MAGIC     o.order_amount AS order_amount_paise,
# MAGIC     round(o.order_amount / 100.0, 2) AS revenue_inr
# MAGIC     FROM (
# MAGIC     SELECT *,
# MAGIC            row_number() OVER (PARTITION BY order_id ORDER BY etl_created_ts DESC) AS rn
# MAGIC     FROM ecommerce.silver.orders
# MAGIC ) o
# MAGIC JOIN ecommerce.silver.customers c ON o.customer_id = c.customer_id
# MAGIC JOIN ecommerce.silver.products  p ON o.product_id  = p.product_id
# MAGIC WHERE o.rn = 1;
# MAGIC
# MAGIC select * from ecommerce.gold.order_facts;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ecommerce.gold.daily_sales_summary AS
# MAGIC SELECT
# MAGIC     order_date,
# MAGIC     count(DISTINCT order_id)    AS total_orders,
# MAGIC     count(DISTINCT customer_id) AS active_customers,
# MAGIC     sum(quantity)               AS total_units_sold,
# MAGIC     round(sum(revenue_inr), 2)  AS total_revenue_inr,
# MAGIC     round(avg(revenue_inr), 2)  AS avg_order_value_inr
# MAGIC FROM ecommerce.gold.order_facts
# MAGIC GROUP BY order_date;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ecommerce.gold.category_sales_summary AS
# MAGIC SELECT
# MAGIC     category,
# MAGIC     count(DISTINCT order_id)   AS total_orders,
# MAGIC     sum(quantity)              AS total_units_sold,
# MAGIC     round(sum(revenue_inr), 2) AS total_revenue_inr,
# MAGIC     round(100.0 * sum(revenue_inr) / sum(sum(revenue_inr)) OVER (), 2) AS revenue_share_pct
# MAGIC FROM ecommerce.gold.order_facts
# MAGIC GROUP BY category;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Customer-level analytics: spend, frequency, recency
# MAGIC CREATE OR REPLACE TABLE ecommerce.gold.customer_summary AS
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     customer_name,
# MAGIC     city,
# MAGIC     tier,
# MAGIC     count(DISTINCT order_id)   AS total_orders,
# MAGIC     round(sum(revenue_inr), 2) AS total_spend_inr,
# MAGIC     round(avg(revenue_inr), 2) AS avg_order_value_inr,
# MAGIC     min(order_date)            AS first_order_date,
# MAGIC     max(order_date)            AS last_order_date
# MAGIC FROM ecommerce.gold.order_facts
# MAGIC GROUP BY customer_id, customer_name, city, tier;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Product performance: best sellers and revenue rank
# MAGIC CREATE OR REPLACE TABLE ecommerce.gold.product_sales_summary AS
# MAGIC SELECT
# MAGIC     product_id,
# MAGIC     product_name,
# MAGIC     category,
# MAGIC     round(unit_price / 100.0, 2) AS unit_price_inr,
# MAGIC     sum(quantity)              AS total_units_sold,
# MAGIC     round(sum(revenue_inr), 2) AS total_revenue_inr,
# MAGIC     dense_rank() OVER (ORDER BY sum(revenue_inr) DESC) AS revenue_rank
# MAGIC FROM ecommerce.gold.order_facts
# MAGIC GROUP BY product_id, product_name, category, unit_price;
# MAGIC
# MAGIC