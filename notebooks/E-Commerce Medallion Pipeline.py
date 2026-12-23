# Databricks notebook source
# MAGIC %md
# MAGIC # E-Commerce Medallion Pipeline (Bronze → Silver → Gold)
# MAGIC
# MAGIC Sample e-commerce pipeline in the `hermes` catalog.
# MAGIC
# MAGIC * **Bronze** — raw CSVs ingested as-is from the landing volume `hermes.bronze.landing` into Delta tables.
# MAGIC * **Silver** — cleaned and validated data: deduplicated, trimmed, typed, and quality-filtered.
# MAGIC * **Gold** — analytics-ready star schema: `dim_` and `fact_` tables in `hermes.gold`.

# COMMAND ----------

# DBTITLE 1,Bronze section header
# MAGIC %md
# MAGIC ## Bronze — Ingest raw CSVs from the landing volume

# COMMAND ----------

# DBTITLE 1,Bronze ingest — raw CSVs to Delta
from pyspark.sql import functions as F

landing = "/Volumes/hermes/bronze/landing"
files = {
    "customers":   "customers.csv",
    "products":    "products.csv",
    "orders":      "orders.csv",
    "order_items": "order_items.csv",
}
for name, fname in files.items():
    df = (spark.read.format("csv")
          .option("header", "true")
          .option("inferSchema", "true")
          .load(f"{landing}/{fname}"))
    df.write.format("delta").mode("overwrite").saveAsTable(f"hermes.bronze.{name}")
    print(f"hermes.bronze.{name}: {df.count()} rows ingested")

# COMMAND ----------

# DBTITLE 1,Silver section header
# MAGIC %md
# MAGIC ## Silver — Clean and validate

# COMMAND ----------

# DBTITLE 1,Silver cleaning — dedupe, type, filter
customers = (spark.table("hermes.bronze.customers")
             .withColumn("email", F.lower(F.trim("email")))
             .withColumn("country", F.initcap(F.trim("country")))
             .dropDuplicates(["customer_id"])
             .na.drop(subset=["customer_id", "email"]))

products = (spark.table("hermes.bronze.products")
            .dropDuplicates(["product_id"])
            .withColumn("price", F.round(F.col("price").cast("double"), 2))
            .filter(F.col("price") > 0))

orders = (spark.table("hermes.bronze.orders")
          .dropDuplicates(["order_id"])
          .withColumn("order_date", F.to_date("order_date"))
          .na.drop(subset=["order_id", "customer_id", "order_date"]))

order_items = (spark.table("hermes.bronze.order_items")
              .dropDuplicates(["order_item_id"])
              .na.drop(subset=["order_id", "product_id"])
              .withColumn("quantity", F.col("quantity").cast("int"))
              .filter(F.col("quantity") > 0))

for name, df in [("customers", customers), ("products", products),
                 ("orders", orders), ("order_items", order_items)]:
    df.write.format("delta").mode("overwrite").saveAsTable(f"hermes.silver.{name}")
    print(f"hermes.silver.{name}: {df.count()} rows")

# COMMAND ----------

# DBTITLE 1,Gold dimensions header
# MAGIC %md
# MAGIC ## Gold — Dimension tables

# COMMAND ----------

# DBTITLE 1,Gold dimensions — dim_customers, dim_products
dim_customers = (spark.table("hermes.silver.customers")
                .select(F.col("customer_id").cast("long").alias("customer_key"),
                        "customer_id", "first_name", "last_name", "email", "country",
                        F.year("signup_date").alias("signup_year")))

dim_products = (spark.table("hermes.silver.products")
                .select(F.col("product_id").cast("long").alias("product_key"),
                        "product_id", "product_name", "category", "price"))

for name, df in [("dim_customers", dim_customers), ("dim_products", dim_products)]:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"hermes.gold.{name}")
    print(f"hermes.gold.{name}: {df.count()} rows")

# COMMAND ----------

# DBTITLE 1,Gold facts header
# MAGIC %md
# MAGIC ## Gold — Fact tables

# COMMAND ----------

# DBTITLE 1,Gold facts — fact_orders, fact_order_items
fact_orders = (spark.table("hermes.silver.orders")
              .join(spark.table("hermes.silver.customers").select("customer_id"), "customer_id", "inner")
              .select("order_id", "customer_id", "order_date", "status",
                      F.year("order_date").alias("order_year"),
                      F.month("order_date").alias("order_month")))

fact_order_items = (spark.table("hermes.silver.order_items")
                   .join(spark.table("hermes.silver.products").select("product_id"), "product_id", "inner")
                   .withColumn("line_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
                   .select("order_item_id", "order_id", "product_id", "quantity", "unit_price", "line_amount"))

for name, df in [("fact_orders", fact_orders), ("fact_order_items", fact_order_items)]:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"hermes.gold.{name}")
    print(f"hermes.gold.{name}: {df.count()} rows")

# COMMAND ----------

# DBTITLE 1,Validation header
# MAGIC %md
# MAGIC ## Validation — Revenue by category and gold table counts

# COMMAND ----------

# DBTITLE 1,Validate gold tables
display(spark.sql("""
    SELECT p.category,
           ROUND(SUM(oi.line_amount), 2) AS revenue,
           COUNT(DISTINCT oi.order_id)  AS orders
    FROM hermes.gold.fact_order_items oi
    JOIN hermes.gold.dim_products p ON p.product_id = oi.product_id
    GROUP BY p.category
    ORDER BY revenue DESC
"""))

for t in ("dim_customers", "dim_products", "fact_orders", "fact_order_items"):
    print(f"hermes.gold.{t}: {spark.table(f'hermes.gold.{t}').count()} rows")