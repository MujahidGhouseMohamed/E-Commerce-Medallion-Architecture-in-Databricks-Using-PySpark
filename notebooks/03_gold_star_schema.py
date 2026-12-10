# Databricks notebook source
# MAGIC %md
# MAGIC # 03 Gold: snowflake schema + business marts (PySpark)
# MAGIC Fact grain: one row per order line. `dim_product` points to `dim_category` and `dim_supplier` (snowflake);
# MAGIC `dim_product_star` is the flattened star version.

# COMMAND ----------
from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = "workspace"
SILVER = f"{CATALOG}.py_silver"
GOLD = f"{CATALOG}.py_gold"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {GOLD}")


def save_gold(name, df):
    (df.write.mode("overwrite").option("overwriteSchema", "true")
       .saveAsTable(f"{GOLD}.{name}"))
    print(f"{GOLD}.{name}: {spark.table(f'{GOLD}.{name}').count()} rows")

# COMMAND ----------
# MAGIC %md ## Dimensions

# COMMAND ----------
# dim_date (generated, not sourced)
dim_date = (
    spark.range(1)
    .select(F.explode(F.sequence(
        F.lit("2022-01-01").cast("date"),
        F.lit("2025-12-31").cast("date"),
        F.expr("INTERVAL 1 DAY"))).alias("full_date"))
    .select(
        F.date_format("full_date", "yyyyMMdd").cast("int").alias("date_key"),
        "full_date",
        F.year("full_date").alias("year"),
        F.quarter("full_date").alias("quarter"),
        F.month("full_date").alias("month"),
        F.date_format("full_date", "MMMM").alias("month_name"),
        F.dayofmonth("full_date").alias("day_of_month"),
        F.weekofyear("full_date").alias("week_of_year"),
        F.date_format("full_date", "EEEE").alias("day_name"),
        F.dayofweek("full_date").isin(1, 7).alias("is_weekend"),
    ))
save_gold("dim_date", dim_date)

# COMMAND ----------
# dim_customer (adds US region)
region = (F.when(F.col("state") == "PA", "Northeast")
           .when(F.col("state") == "OH", "Midwest")
           .when(F.col("state").isin("FL", "TX"), "South")
           .when(F.col("state").isin("CA", "OR", "WA"), "West")
           .otherwise("Other"))

dim_customer = (spark.table(f"{SILVER}.customers").select(
    "customer_id", "full_name", "first_name", "last_name", "email", "phone",
    "city", "state", region.alias("region"), "signup_date",
    F.year("signup_date").alias("signup_year")))
save_gold("dim_customer", dim_customer)

# COMMAND ----------
# dim_category and dim_supplier (snowflaked out of product)
dim_category = spark.table(f"{SILVER}.categories").select("category_id", "category_name")
save_gold("dim_category", dim_category)

dim_supplier = spark.table(f"{SILVER}.suppliers").select(
    "supplier_id", "supplier_name", "contact_email", F.col("state").alias("supplier_state"))
save_gold("dim_supplier", dim_supplier)

# COMMAND ----------
# dim_product (FKs to category and supplier)
price_tier = (F.when(F.col("price") < 10, "Budget")
               .when(F.col("price") < 20, "Mid")
               .otherwise("Premium"))

dim_product = (spark.table(f"{SILVER}.products").select(
    "product_id", "product_name", "category_id", "supplier_id", "price", "cost", "unit_margin",
    F.round(F.col("unit_margin") / F.col("price") * 100, 1).alias("margin_pct"),
    price_tier.alias("price_tier"),
    "quantity_on_hand", "reorder_level", "needs_reorder", "is_discontinued"))
save_gold("dim_product", dim_product)

# COMMAND ----------
# dim_product_star: flattened version for a pure star schema
dim_product_star = (
    dim_product.alias("p")
    .join(dim_category.alias("c"), "category_id")
    .join(dim_supplier.alias("s"), "supplier_id", "left")
    .select("product_id", "product_name", "price", "cost", "price_tier", "is_discontinued",
            "category_id", "category_name", "supplier_id", "supplier_name", "supplier_state"))
save_gold("dim_product_star", dim_product_star)

# COMMAND ----------
# MAGIC %md ## Fact table

# COMMAND ----------
oi = spark.table(f"{SILVER}.order_items").select(
    "order_item_id", "order_id", "product_id", "quantity", "unit_price", "line_total")
o = spark.table(f"{SILVER}.orders").select(
    "order_id", "customer_id", "order_date", "shipped_date", "status", "coupon_code")
p = spark.table(f"{SILVER}.products").select("product_id", F.col("cost").alias("unit_cost"))

fact_order_items = (
    oi.join(o, "order_id")
      .join(p, "product_id")
      .select(
          "order_item_id",
          "order_id",                                   # degenerate dimension
          "customer_id",
          "product_id",
          F.date_format("order_date", "yyyyMMdd").cast("int").alias("order_date_key"),
          F.date_format("shipped_date", "yyyyMMdd").cast("int").alias("shipped_date_key"),
          "order_date",
          "shipped_date",
          "status",
          (F.col("status") == "cancelled").alias("is_cancelled"),
          "coupon_code",
          F.col("coupon_code").isNotNull().alias("has_coupon"),
          "quantity",
          "unit_price",
          "unit_cost",
          "line_total",
          (F.col("quantity") * F.col("unit_cost")).alias("line_cost"),
          (F.col("line_total") - F.col("quantity") * F.col("unit_cost")).alias("line_profit"),
          F.datediff("shipped_date", "order_date").alias("days_to_ship"),
      ))
save_gold("fact_order_items", fact_order_items)

# COMMAND ----------
# MAGIC %md ## Business marts (read back the saved gold tables)

# COMMAND ----------
fact = spark.table(f"{GOLD}.fact_order_items")
active = fact.filter(~F.col("is_cancelled"))

# mart_sales_by_category_month
mart_sales = (
    active.alias("f")
    .join(spark.table(f"{GOLD}.dim_date").alias("d"), F.col("f.order_date_key") == F.col("d.date_key"))
    .join(spark.table(f"{GOLD}.dim_product").alias("p"), F.col("f.product_id") == F.col("p.product_id"))
    .join(spark.table(f"{GOLD}.dim_category").alias("cat"), F.col("p.category_id") == F.col("cat.category_id"))
    .groupBy("d.year", "d.month", "d.month_name", "cat.category_name")
    .agg(F.countDistinct("f.order_id").alias("orders"),
         F.sum("f.quantity").alias("units_sold"),
         F.sum("f.line_total").alias("revenue"),
         F.sum("f.line_profit").alias("profit"))
    .withColumn("margin_pct", F.round(F.col("profit") / F.col("revenue") * 100, 1)))
save_gold("mart_sales_by_category_month", mart_sales)

# COMMAND ----------
# mart_customer_360 (left join keeps never-purchased customers; window function for rank)
order_totals = (active.groupBy("customer_id").agg(
    F.countDistinct("order_id").alias("total_orders"),
    F.sum("line_total").alias("lifetime_revenue"),
    F.min("order_date").alias("first_order_date"),
    F.max("order_date").alias("last_order_date")))

mart_c360 = (
    spark.table(f"{GOLD}.dim_customer")
    .join(order_totals, "customer_id", "left")
    .withColumn("total_orders", F.coalesce(F.col("total_orders"), F.lit(0)))
    .withColumn("lifetime_revenue", F.coalesce(F.col("lifetime_revenue"), F.lit(0)))
    .withColumn("customer_segment",
                F.when(F.col("total_orders") == 0, "Never purchased")
                 .when(F.col("total_orders") == 1, "One-time")
                 .otherwise("Repeat"))
    .withColumn("revenue_rank", F.rank().over(Window.orderBy(F.col("lifetime_revenue").desc())))
    .select("customer_id", "full_name", "city", "state", "region", "signup_date",
            "total_orders", "lifetime_revenue", "first_order_date", "last_order_date",
            "customer_segment", "revenue_rank"))
save_gold("mart_customer_360", mart_c360)

# COMMAND ----------
# mart_inventory_status (derived-table style subquery = aggregated DataFrame joined back)
units_sold = active.groupBy("product_id").agg(F.sum("quantity").alias("units_sold"))

mart_inventory = (
    spark.table(f"{GOLD}.dim_product").alias("p")
    .join(spark.table(f"{GOLD}.dim_category").alias("cat"), "category_id")
    .join(spark.table(f"{GOLD}.dim_supplier").alias("s"), "supplier_id", "left")
    .join(units_sold, "product_id", "left")
    .withColumn("units_sold", F.coalesce(F.col("units_sold"), F.lit(0)))
    .withColumn("stock_status",
                F.when(F.col("is_discontinued"), "Discontinued")
                 .when(F.col("quantity_on_hand") == 0, "Out of stock")
                 .when(F.col("quantity_on_hand") <= F.col("reorder_level"), "Reorder now")
                 .otherwise("OK"))
    .select("product_id", "product_name", "category_name", "supplier_name",
            "quantity_on_hand", "reorder_level", "units_sold", "stock_status"))
save_gold("mart_inventory_status", mart_inventory)
