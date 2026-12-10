# Databricks notebook source
# MAGIC %md
# MAGIC # 01 Bronze: raw ingestion (PySpark)
# MAGIC Copies each source table as-is into `py_bronze` and adds `ingestion_timestamp`. No cleaning here.

# COMMAND ----------
from pyspark.sql import functions as F

CATALOG = "workspace"
SRC = f"{CATALOG}.gs_raw"
BRONZE = f"{CATALOG}.py_bronze"
TABLES = ["categories", "customers", "suppliers", "products", "orders", "order_items"]

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {BRONZE}")

# COMMAND ----------
for t in TABLES:
    df = spark.table(f"{SRC}.{t}").withColumn("ingestion_timestamp", F.current_timestamp())
    (df.write.mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(f"{BRONZE}.{t}"))
    n = spark.table(f"{BRONZE}.{t}").count()
    print(f"{BRONZE}.{t}: {n} rows")
