# ⚡ E-Commerce Medallion Architecture in Databricks Using PySpark

An end-to-end ETL pipeline built on **Databricks** with the **PySpark DataFrame API**, following the **Medallion Architecture** (Bronze → Silver → Gold). Raw garden-shop e-commerce data is ingested as Delta tables, cleaned and conformed with PySpark in Silver, modelled into a **star schema** in Gold, and the whole flow is triggered and scheduled by **Apache Airflow**.

> This is the PySpark counterpart of *E-Commerce Medallion Architecture Data Pipeline Using SQL* — same data and layers, rebuilt with the DataFrame API instead of SQL.

---

## 📌 Overview

| Component | Tool | Role |
|---|---|---|
| Platform | Databricks Free Edition (serverless) | Compute, notebooks, Unity Catalog |
| Storage | Delta Lake | ACID tables for every layer |
| Transformation | PySpark (DataFrame API) | Cleaning, joins, aggregations, modelling |
| Orchestration | Apache Airflow (WSL Ubuntu) | Triggers and schedules the Databricks job |

---

## 🏗️ Architecture

```mermaid
flowchart LR
    A[Raw CSV files] -->|upload| B[(Bronze<br/>raw Delta tables)]
    B -->|PySpark: clean, dedupe, cast| C[(Silver<br/>cleaned tables)]
    C -->|PySpark: joins, aggregations| D[(Gold<br/>star schema + KPIs)]
    E[Apache Airflow DAG] -.triggers.-> F[Databricks Job]
    F --> B
    F --> C
    F --> D
```

All tables live in the Unity Catalog catalog **`workspace`**, one schema per layer:

```
workspace
├── bronze   → raw data, as ingested
├── silver   → cleaned and validated data
└── gold     → business-ready star schema and KPI tables
```

---

## 🗂️ Dataset

| Table | Description |
|---|---|
| `customers` | Customer details |
| `orders` | Order headers (customer, date, status) |
| `order_items` | Line items per order (product, quantity, price) |
| `products` | Product catalogue |
| `categories` | Product categories |
| `suppliers` | Supplier details |

---

## 🥉🥈🥇 Medallion Layers

### 🥉 Bronze — Raw ingestion
- The six CSV files are loaded into `workspace.bronze` as managed **Delta tables**.
- Data is kept as-is so any layer can be rebuilt from the raw source.

### 🥈 Silver — Cleaned and conformed (PySpark)
- `dropDuplicates()` on primary keys
- Null handling with `na.drop()` / `na.fill()` and `coalesce()`
- Text cleanup with `trim()`, `lower()` / `initcap()`
- Type casting with `cast()` and `to_date()`
- Invalid records filtered with `filter()` (e.g. negative quantity or price)
- Written back with `saveAsTable("workspace.silver.<table>")`

### 🥇 Gold — Business layer (star schema)

| Table | Type | Description |
|---|---|---|
| `fact_sales` | Fact | One row per order line with quantity, price and line revenue |
| `dim_customer` | Dimension | Customer attributes |
| `dim_product` | Dimension | Product with category and supplier |
| `dim_date` | Dimension | Calendar attributes for order dates |
| `category_revenue` | KPI | Revenue and orders per category |
| `monthly_sales` | KPI | Revenue trend by month |
| `top_customers` | KPI | Customers ranked by total spend |

```mermaid
erDiagram
    fact_sales }o--|| dim_customer : customer_id
    fact_sales }o--|| dim_product : product_id
    fact_sales }o--|| dim_date : order_date
```

---

## 🧪 Sample Transformation

```python
from pyspark.sql import functions as F

orders = spark.read.table("workspace.bronze.orders")

orders_silver = (
    orders
    .dropDuplicates(["order_id"])
    .na.drop(subset=["order_id", "customer_id"])
    .withColumn("order_date", F.to_date("order_date"))
    .withColumn("status", F.lower(F.trim("status")))
)

(orders_silver.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("workspace.silver.orders"))
```

---

## 🧠 PySpark Concepts Used

- DataFrame transformations: `select`, `withColumn`, `filter`, `when` / `otherwise`
- Joins: inner, left, `left_semi` and `left_anti`
- Aggregations with `groupBy().agg()` (`sum`, `count`, `countDistinct`, `avg`)
- Window functions (`row_number`, `rank`, running totals) via `Window.partitionBy().orderBy()`
- Broadcast joins for small dimension tables
- Writing Delta tables with `saveAsTable` and overwrite mode

---

## 🔄 SQL vs PySpark Version

| Aspect | SQL version | PySpark version |
|---|---|---|
| Transformation style | Declarative SQL (CTAS) | DataFrame API in Python |
| Reusability | Copy-paste queries | Reusable Python functions |
| Testing | Harder to unit test | Functions can be unit tested |
| Output | Same Bronze / Silver / Gold tables | Same Bronze / Silver / Gold tables |

---

## 📁 Project Structure

```
ecommerce-medallion-pyspark/
├── notebooks/
│   ├── 01_bronze_ingestion.py
│   ├── 02_silver_transformations.py
│   └── 03_gold_star_schema.py
|   └── 04_analytics.py
├── airflow/
|   └── scripts
|   |    └── pysql.py
│   └── dags/
│       └── databricks_pyspark_medallion_etl.py              # Source CSV files
└── README.md
```

---

## ⚙️ Orchestration with Airflow

Airflow runs locally in **WSL Ubuntu** and triggers a **Databricks Job** that runs the three notebooks in order:

```
bronze_ingestion  >>  silver_transformations  >>  gold_star_schema
```

**Setup**
1. In Databricks, create a Job with the three notebooks as dependent tasks.
2. Generate a Databricks personal access token.
3. Install the provider in the Airflow environment:
   ```bash
   pip install apache-airflow-providers-databricks
   ```
4. Add an Airflow connection `databricks_default` with your workspace URL as host and the token as password.
5. Put the DAG file in `~/airflow/dags/`, enable it in the Airflow UI and trigger it.

> ⚠️ Keep tokens in Airflow connections — never commit them to the repo.

---

## 🚀 How to Run

1. Sign up for **Databricks Free Edition**.
2. Create schemas `bronze`, `silver` and `gold` in the `workspace` catalog.
3. Upload the CSVs from `data/raw/` into `workspace.bronze`.
4. Import the notebooks from `notebooks/` and run them in order (or via the Airflow DAG).
5. Check the output:
   ```python
   spark.read.table("workspace.gold.category_revenue") \
        .orderBy(F.desc("total_revenue")).show()
   ```

---

## ✅ Results

- Complete Bronze → Silver → Gold pipeline written in PySpark
- Analytics-ready star schema on Delta Lake
- Automated end-to-end run triggered from Airflow
- Same outputs as the SQL version, making the two approaches easy to compare

---

## 🔮 Future Improvements

- Incremental loads with Delta `MERGE` (`DeltaTable.merge`)
- Unit tests for transformation functions with `pytest`
- Data-quality checks as a separate Airflow / Databricks task
- Databricks SQL dashboard on the Gold layer

---

## 👤 Author

**Mujahid Ghouse Mohamed** — B.Tech AI & Data Science · Aspiring Data Engineer
GitHub: [@MujahidGhouseMohamed](https://github.com/MujahidGhouseMohamed)
