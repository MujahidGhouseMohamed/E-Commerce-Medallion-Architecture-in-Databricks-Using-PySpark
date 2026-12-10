# Databricks notebook source
# MAGIC %md
# MAGIC # 04 Analytics practice in PySpark (run by hand AFTER the job; NOT a job task)
# MAGIC Each cell is the DataFrame-API version of an SQL concept. Compare with `04_analytics_queries.sql` from the SQL project.

# COMMAND ----------
from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = "workspace"
GOLD = f"{CATALOG}.py_gold"

fact = spark.table(f"{GOLD}.fact_order_items")
dim_customer = spark.table(f"{GOLD}.dim_customer")
dim_product = spark.table(f"{GOLD}.dim_product")
dim_category = spark.table(f"{GOLD}.dim_category")
dim_supplier = spark.table(f"{GOLD}.dim_supplier")
dim_date = spark.table(f"{GOLD}.dim_date")
c360 = spark.table(f"{GOLD}.mart_customer_360")
active = fact.filter(~F.col("is_cancelled"))   # cancelled orders excluded from revenue

# COMMAND ----------
# 1. MULTI-TABLE INNER JOIN: revenue by category and customer region
display(
    active.join(dim_product, "product_id")
          .join(dim_category, "category_id")
          .join(dim_customer, "customer_id")
          .groupBy("category_name", "region")
          .agg(F.sum("line_total").alias("revenue"), F.sum("line_profit").alias("profit"))
          .orderBy(F.desc("revenue")))

# COMMAND ----------
# 2. LEFT ANTI JOIN (NOT EXISTS): customers who never ordered
display(dim_customer.join(fact, "customer_id", "left_anti").select("customer_id", "full_name", "city"))

# COMMAND ----------
# 3. LEFT SEMI JOIN (IN / EXISTS): customers who bought a Houseplant
houseplant_buyers = (fact.join(dim_product, "product_id")
                         .join(dim_category, "category_id")
                         .filter(F.col("category_name") == "Houseplants")
                         .select("customer_id").distinct())
display(dim_customer.join(houseplant_buyers, "customer_id", "left_semi").select("customer_id", "full_name"))

# COMMAND ----------
# 4. SCALAR SUBQUERY: products priced above the overall average (aggregate first, then filter)
avg_price = float(dim_product.agg(F.avg("price")).first()[0])
display(dim_product.filter(F.col("price") > avg_price)
                   .select("product_name", "price").orderBy(F.desc("price")))

# COMMAND ----------
# 5. CORRELATED SUBQUERY -> window function: products priced above the average of their own category
w_category = Window.partitionBy("category_id")
display(dim_product.withColumn("category_avg_price", F.avg("price").over(w_category))
                   .filter(F.col("price") > F.col("category_avg_price"))
                   .select("product_name", "category_id", "price", "category_avg_price"))

# COMMAND ----------
# 6. EXISTS: suppliers with at least one product that needs reorder
display(dim_supplier.join(dim_product.filter(F.col("needs_reorder")), "supplier_id", "left_semi")
                    .select("supplier_name"))

# COMMAND ----------
# 7. ROW_NUMBER: top-revenue product in each category
product_revenue = (active.join(dim_product, "product_id")
                         .join(dim_category, "category_id")
                         .groupBy("category_name", "product_name")
                         .agg(F.sum("line_total").alias("revenue")))
w_rank = Window.partitionBy("category_name").orderBy(F.desc("revenue"))
display(product_revenue.withColumn("rn", F.row_number().over(w_rank))
                       .filter(F.col("rn") == 1)
                       .select("category_name", "product_name", "revenue"))

# COMMAND ----------
# 8. LAG: days between a customer's consecutive orders
customer_orders = active.select("customer_id", "order_id", "order_date").distinct()
w_cust = Window.partitionBy("customer_id").orderBy("order_date")
display(customer_orders
        .withColumn("previous_order_date", F.lag("order_date").over(w_cust))
        .withColumn("days_since_previous", F.datediff("order_date", "previous_order_date"))
        .orderBy("customer_id", "order_date"))

# COMMAND ----------
# 9. RUNNING TOTAL: cumulative daily revenue
daily = active.groupBy("order_date").agg(F.sum("line_total").alias("revenue"))
w_run = Window.orderBy("order_date").rowsBetween(Window.unboundedPreceding, Window.currentRow)
display(daily.withColumn("running_revenue", F.sum("revenue").over(w_run)).orderBy("order_date"))

# COMMAND ----------
# 10. ROLLUP: subtotals by region, then state
display(active.join(dim_customer, "customer_id")
              .rollup("region", "state")
              .agg(F.sum("line_total").alias("revenue"))
              .orderBy("region", "state"))

# COMMAND ----------
# 11. PIVOT: revenue per category, one column per month
months = ["January", "February", "March", "April", "May", "June"]
display(active.join(dim_date, active["order_date_key"] == dim_date["date_key"])
              .join(dim_product, "product_id")
              .join(dim_category, "category_id")
              .groupBy("category_name")
              .pivot("month_name", months)
              .agg(F.sum("line_total")))

# COMMAND ----------
# 12. SET OPERATIONS: intersect / subtract / union on customers by quarter
q1 = (active.filter(F.col("order_date").between("2024-01-01", "2024-03-31"))
            .select("customer_id").distinct())
q2 = (active.filter(F.col("order_date").between("2024-04-01", "2024-06-30"))
            .select("customer_id").distinct())
print("Ordered in BOTH Q1 and Q2 (INTERSECT):")
display(q1.intersect(q2))
print("Ordered in Q1 but NOT Q2 (EXCEPT / subtract):")
display(q1.subtract(q2))
print("Ordered in Q1 or Q2 (UNION):")
display(q1.union(q2).distinct())

# COMMAND ----------
# 13. SELF JOIN: pairs of customers living in the same city
a, b = dim_customer.alias("a"), dim_customer.alias("b")
display(a.join(b, (F.col("a.city") == F.col("b.city")) & (F.col("a.customer_id") < F.col("b.customer_id")))
         .select(F.col("a.full_name").alias("customer_1"),
                 F.col("b.full_name").alias("customer_2"),
                 F.col("a.city").alias("city")))

# COMMAND ----------
# 14. CROSS JOIN: every category x month grid, exposing months with ZERO sales
months_df = (dim_date.filter((F.col("year") == 2024) & (F.col("month") <= 6))
                     .select("month", "month_name").distinct())
monthly = (active.join(dim_product, "product_id")
                 .filter(F.year("order_date") == 2024)
                 .withColumn("month", F.month("order_date"))
                 .groupBy("category_id", "month")
                 .agg(F.sum("line_total").alias("revenue")))
display(dim_category.crossJoin(months_df)
                    .join(monthly, ["category_id", "month"], "left")
                    .fillna({"revenue": 0})
                    .select("category_name", "month_name", "month", "revenue")
                    .orderBy("category_name", "month"))

# COMMAND ----------
# 15. NTILE: split customers into spend quartiles
display(c360.filter(F.col("total_orders") > 0)
            .withColumn("spend_quartile", F.ntile(4).over(Window.orderBy(F.desc("lifetime_revenue"))))
            .select("customer_id", "full_name", "lifetime_revenue", "spend_quartile"))

# COMMAND ----------
# 16. BROADCAST JOIN + query plan (good interview topic: small dimension broadcast to every executor)
joined = active.join(F.broadcast(dim_product), "product_id")
joined.explain()

# COMMAND ----------
# 17. MIXING SQL AND DataFrames: register a temp view and query it with SQL
dim_customer.createOrReplaceTempView("v_customers")
display(spark.sql("SELECT region, COUNT(*) AS customers FROM v_customers GROUP BY region ORDER BY customers DESC"))

# COMMAND ----------
# 18. DATA QUALITY AUDIT: rows per layer and rejected rows
rows = []
for t in ["orders", "order_items", "customers", "products"]:
    rows.append((t,
                 spark.table(f"{CATALOG}.py_bronze.{t}").count(),
                 spark.table(f"{CATALOG}.py_silver.{t}").count(),
                 spark.table(f"{CATALOG}.py_silver.rejected_{t}").count()))
display(spark.createDataFrame(rows, ["table", "bronze_rows", "silver_rows", "rejected_rows"]))
