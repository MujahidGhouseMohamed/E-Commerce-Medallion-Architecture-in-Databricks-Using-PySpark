# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Silver: clean, type and validate (PySpark)
# MAGIC * `'null'` text and `'-'` dates become real NULLs, text becomes proper types, casing is standardised.
# MAGIC * Data-quality rules replace the SQL `EXPECT` constraints:
# MAGIC   * **hard rules**: failing rows are removed from silver and saved in `py_silver.rejected_<table>` with the names of the failed rules
# MAGIC   * **warn rules**: only the number of violations is reported

# COMMAND ----------
from pyspark.sql import functions as F

CATALOG = "workspace"
BRONZE = f"{CATALOG}.py_bronze"
SILVER = f"{CATALOG}.py_silver"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SILVER}")

# COMMAND ----------
def clean_text(col_name):
    """Trim; turn '', 'null' and '-' into a real NULL."""
    s = F.trim(F.col(col_name).cast("string"))
    return F.when(s.isin("", "null", "-"), F.lit(None).cast("string")).otherwise(s)


def split_by_rules(df, hard_rules, warn_rules=None):
    """hard_rules / warn_rules: {rule_name: Column that must be TRUE for a good row}.
    A NULL result counts as a violation. Returns (clean_df, rejected_df, warn_counts)."""
    failed = F.array(*[
        F.when(~F.coalesce(cond, F.lit(False)), F.lit(name))
        for name, cond in hard_rules.items()
    ])
    flagged = df.withColumn("_failed_rules", F.filter(failed, lambda x: x.isNotNull()))
    clean = flagged.filter(F.size("_failed_rules") == 0).drop("_failed_rules")
    rejected = flagged.filter(F.size("_failed_rules") > 0)

    warn_counts = {}
    for name, cond in (warn_rules or {}).items():
        warn_counts[name] = df.filter(~F.coalesce(cond, F.lit(False))).count()
    return clean, rejected, warn_counts


def save_silver(name, df, hard_rules, warn_rules=None):
    clean, rejected, warn_counts = split_by_rules(df, hard_rules, warn_rules)
    (clean.write.mode("overwrite").option("overwriteSchema", "true")
          .saveAsTable(f"{SILVER}.{name}"))
    (rejected.write.mode("overwrite").option("overwriteSchema", "true")
             .saveAsTable(f"{SILVER}.rejected_{name}"))
    print(f"{name}: kept={spark.table(f'{SILVER}.{name}').count()} "
          f"rejected={spark.table(f'{SILVER}.rejected_{name}').count()} warnings={warn_counts}")

# COMMAND ----------
# CATEGORIES
categories = (spark.table(f"{BRONZE}.categories").select(
    F.col("category_id").cast("int").alias("category_id"),
    F.trim("category_name").alias("category_name"),
    "ingestion_timestamp"))

save_silver("categories", categories, {
    "valid_category_id": F.col("category_id").isNotNull(),
    "valid_category_name": F.col("category_name").isNotNull() & (F.col("category_name") != ""),
})

# COMMAND ----------
# CUSTOMERS
customers = (spark.table(f"{BRONZE}.customers").select(
    F.col("customer_id").cast("int").alias("customer_id"),
    F.initcap(F.trim("first_name")).alias("first_name"),
    F.initcap(F.trim("last_name")).alias("last_name"),
    F.lower(F.trim("email")).alias("email"),
    clean_text("phone").alias("phone"),
    F.trim("city").alias("city"),
    F.upper(F.trim("state")).alias("state"),
    F.expr("try_cast(signup_date AS DATE)").alias("signup_date"),
    "ingestion_timestamp",
).withColumn("full_name", F.concat_ws(" ", "first_name", "last_name")))

save_silver("customers", customers,
    hard_rules={
        "valid_customer_id": F.col("customer_id").isNotNull(),
        "valid_email": F.col("email").like("%@%"),
        "valid_signup_date": F.col("signup_date").isNotNull(),
    },
    warn_rules={"phone_present": F.col("phone").isNotNull()})

# COMMAND ----------
# SUPPLIERS
suppliers = (spark.table(f"{BRONZE}.suppliers").select(
    F.col("supplier_id").cast("int").alias("supplier_id"),
    F.trim("supplier_name").alias("supplier_name"),
    clean_text("contact_email").alias("contact_email"),
    F.upper(F.trim("state")).alias("state"),
    "ingestion_timestamp"))

save_silver("suppliers", suppliers,
    hard_rules={"valid_supplier_id": F.col("supplier_id").isNotNull()},
    warn_rules={"email_present": F.col("contact_email").isNotNull()})

# COMMAND ----------
# PRODUCTS
products = (spark.table(f"{BRONZE}.products").select(
    F.col("product_id").cast("int").alias("product_id"),
    F.trim("product_name").alias("product_name"),
    F.col("category_id").cast("int").alias("category_id"),
    F.col("supplier_id").cast("int").alias("supplier_id"),
    F.col("price").cast("decimal(10,2)").alias("price"),
    F.col("cost").cast("decimal(10,2)").alias("cost"),
    F.col("quantity_on_hand").cast("int").alias("quantity_on_hand"),
    F.col("reorder_level").cast("int").alias("reorder_level"),
    (F.lower(F.col("discontinued").cast("string")) == "true").alias("is_discontinued"),
    "ingestion_timestamp",
).withColumn("unit_margin", F.col("price") - F.col("cost"))
 .withColumn("needs_reorder", F.col("quantity_on_hand") <= F.col("reorder_level")))

save_silver("products", products,
    hard_rules={
        "valid_product_id": F.col("product_id").isNotNull(),
        "positive_price": F.col("price") > 0,
        "non_negative_cost": F.col("cost") >= 0,
        "non_negative_stock": F.col("quantity_on_hand") >= 0,
    },
    warn_rules={"price_above_cost": F.col("price") >= F.col("cost")})

# COMMAND ----------
# ORDERS ('-' shipped dates become NULL)
orders = (spark.table(f"{BRONZE}.orders").select(
    F.col("order_id").cast("int").alias("order_id"),
    F.col("customer_id").cast("int").alias("customer_id"),
    F.expr("try_cast(order_date AS DATE)").alias("order_date"),
    F.expr("try_cast(nullif(nullif(trim(cast(shipped_date AS STRING)), '-'), 'null') AS DATE)").alias("shipped_date"),
    F.lower(F.trim("status")).alias("status"),
    clean_text("coupon_code").alias("coupon_code"),
    "ingestion_timestamp"))

save_silver("orders", orders,
    hard_rules={
        "valid_order_id": F.col("order_id").isNotNull(),
        "valid_customer_id": F.col("customer_id").isNotNull(),
        "valid_order_date": F.col("order_date").isNotNull(),
        "valid_status": F.col("status").isin("pending", "processing", "shipped", "cancelled"),
    },
    warn_rules={
        "ship_after_order": F.col("shipped_date").isNull() | (F.col("shipped_date") >= F.col("order_date")),
        "shipped_has_date": (F.col("status") != "shipped") | F.col("shipped_date").isNotNull(),
    })

# COMMAND ----------
# ORDER ITEMS
order_items = (spark.table(f"{BRONZE}.order_items").select(
    F.col("order_item_id").cast("int").alias("order_item_id"),
    F.col("order_id").cast("int").alias("order_id"),
    F.col("product_id").cast("int").alias("product_id"),
    F.col("quantity").cast("int").alias("quantity"),
    F.col("unit_price").cast("decimal(10,2)").alias("unit_price"),
    "ingestion_timestamp",
).withColumn("line_total", F.col("quantity") * F.col("unit_price")))

save_silver("order_items", order_items, {
    "valid_item_id": F.col("order_item_id").isNotNull(),
    "valid_order_id": F.col("order_id").isNotNull(),
    "valid_product_id": F.col("product_id").isNotNull(),
    "positive_quantity": F.col("quantity") > 0,
    "positive_unit_price": F.col("unit_price") > 0,
})
