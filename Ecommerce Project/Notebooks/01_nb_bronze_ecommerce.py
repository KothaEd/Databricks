# Databricks notebook source
run_date = dbutils.widgets.get("run_date")
print('Notebook is running for: ', run_date)

# COMMAND ----------

full_refresh = dbutils.widgets.get("full_refresh")
print('Notebook is running for: ', full_refresh)
if full_refresh == "true":
    spark.sql('TRUNCATE table ecommerce.bronze.customers')
    spark.sql('TRUNCATE table ecommerce.bronze.orders')
    spark.sql('TRUNCATE table ecommerce.bronze.products')

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS ecommerce.bronze.customers
# MAGIC AS
# MAGIC SELECT *,
# MAGIC current_timestamp as etl_created_ts,
# MAGIC current_user as etl_created_by,
# MAGIC input_file_name() as etl_filename
# MAGIC  FROM 
# MAGIC read_files(
# MAGIC     concat('/Volumes/ecommerce/bronze/source_files/',:run_date,'/customers.csv'),
# MAGIC     format => 'csv',
# MAGIC     header => true,
# MAGIC     inferSchema => true
# MAGIC )
# MAGIC WHERE 1 = 0;
# MAGIC
# MAGIC INSERT INTO ecommerce.bronze.customers
# MAGIC SELECT *,
# MAGIC current_timestamp as etl_created_ts,
# MAGIC current_user as etl_created_by,
# MAGIC input_file_name() as etl_filename
# MAGIC  FROM 
# MAGIC read_files(
# MAGIC     concat('/Volumes/ecommerce/bronze/source_files/',:run_date,'/customers.csv'),
# MAGIC     format => 'csv',
# MAGIC     header => true,
# MAGIC     inferSchema => true
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS ecommerce.bronze.orders
# MAGIC AS
# MAGIC SELECT *,
# MAGIC current_timestamp as etl_created_ts,
# MAGIC current_user as etl_created_by,
# MAGIC input_file_name() as etl_filename
# MAGIC  FROM 
# MAGIC read_files(
# MAGIC     concat('/Volumes/ecommerce/bronze/source_files/', :run_date, '/orders.json'),
# MAGIC     format => 'json',
# MAGIC     header => true,
# MAGIC     inferSchema => true
# MAGIC )
# MAGIC WHERE 1 = 0;
# MAGIC
# MAGIC INSERT INTO ecommerce.bronze.orders
# MAGIC SELECT *,
# MAGIC current_timestamp as etl_created_ts,
# MAGIC current_user as etl_created_by,
# MAGIC input_file_name() as etl_filename
# MAGIC  FROM 
# MAGIC read_files(
# MAGIC     concat('/Volumes/ecommerce/bronze/source_files/', :run_date, '/orders.json'),
# MAGIC     format => 'json',
# MAGIC     header => true,
# MAGIC     inferSchema => true
# MAGIC );

# COMMAND ----------

from pyspark.sql import functions as F

df_products = (
    spark.read.format("csv")
    .option("header", True)
    .option("inferSchema", True)
    .option("rescuedDataColumn", "_rescued_data")
    .load(f"/Volumes/ecommerce/bronze/source_files/{run_date}/products.csv")
    .withColumn("etl_created_ts", F.current_timestamp())
    .withColumn("etl_created_by", F.lit(spark.sql("SELECT current_user()").first()[0]))
    .withColumn("source_filename", F.col("_metadata.file_path"))
)
df_products.writeTo("ecommerce.bronze.products").createOrReplace()

# df_products.write.mode("append").saveAsTable("ecommerce.bronze.products")