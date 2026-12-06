from pyspark import pipelines as dp
from pyspark.sql.functions import (
    col, sum, count, avg, round, dense_rank, countDistinct
)
from pyspark.sql.window import Window

# ---------- Delivered orders only ----------
@dp.table(name="gold_delivered_orders",
          comment="Only Delivered orders, used for revenue reports")
def gold_delivered_orders():
    return (
        spark.readStream.table("silver_orders")
        .filter(col("order_status") == "Delivered")
    )

# ---------- City ----------
@dp.materialized_view(name="gold_city_sales",
                      comment="Delivered sales by city")
def gold_city_sales():
    df = spark.read.table("gold_delivered_orders")
    agg = (df.groupBy("city")
             .agg(count("*").alias("total_delivered_orders"),
                  sum("order_amount").alias("total_revenue"),
                  round(avg("order_amount"), 2).alias("average_order_value")))
    w = Window.orderBy(col("total_revenue").desc())
    return agg.withColumn("revenue_rank", dense_rank().over(w))

# ---------- Category ----------
@dp.materialized_view(name="gold_category_sales",
                      comment="Delivered sales by category")
def gold_category_sales():
    df = spark.read.table("gold_delivered_orders")
    agg = (df.groupBy("category")
             .agg(count("*").alias("total_delivered_orders"),
                  sum("quantity").alias("total_units_sold"),
                  sum("order_amount").alias("total_revenue"),
                  round(avg("order_amount"), 2).alias("average_order_value")))
    w = Window.orderBy(col("total_revenue").desc())
    return agg.withColumn("revenue_rank", dense_rank().over(w))

# ---------- Product ----------
@dp.materialized_view(name="gold_product_sales",
                      comment="Delivered sales by product")
def gold_product_sales():
    df = spark.read.table("gold_delivered_orders")
    agg = (df.groupBy("product_name")
             .agg(count("*").alias("total_order_records"),
                  sum("quantity").alias("total_units_sold"),
                  sum("order_amount").alias("total_revenue"),
                  round(sum("order_amount") / sum("quantity"), 2)
                      .alias("average_selling_price")))
    w = Window.orderBy(col("total_revenue").desc())
    return agg.withColumn("revenue_rank", dense_rank().over(w))

# ---------- Payment ----------
@dp.materialized_view(name="gold_payment_analysis",
                      comment="Delivered sales by payment mode")
def gold_payment_analysis():
    df = spark.read.table("gold_delivered_orders")
    agg = (df.groupBy("payment_mode")
             .agg(count("*").alias("total_delivered_orders"),
                  sum("order_amount").alias("total_revenue"),
                  round(sum("order_amount") / count("*"), 2)
                      .alias("average_transaction_value")))
    w = Window.orderBy(col("total_revenue").desc())
    return agg.withColumn("revenue_rank", dense_rank().over(w))

# ---------- Order summary (ALL valid orders, every status) ----------
@dp.materialized_view(name="gold_order_summary",
                      comment="Order count and share by status")
def gold_order_summary():
    df = spark.read.table("silver_orders")
    agg = (df.groupBy("order_status")
             .agg(count("*").alias("total_orders"),
                  sum("quantity").alias("total_units"),
                  sum("order_amount").alias("total_order_value")))
    total = Window.partitionBy()
    return agg.withColumn(
        "percentage_of_orders",
        round(col("total_orders") * 100.0 / sum("total_orders").over(total), 2)
    )

# ---------- Overall sales KPIs (delivered only) ----------
@dp.materialized_view(name="gold_sales_summary",
                      comment="Overall delivered sales KPIs")
def gold_sales_summary():
    df = spark.read.table("gold_delivered_orders")
    return df.agg(
        countDistinct("order_id").alias("total_delivered_orders"),
        sum("quantity").alias("total_units_sold"),
        sum("order_amount").alias("total_revenue"),
        round(avg("order_amount"), 2).alias("average_order_value"),
        countDistinct("customer_id").alias("unique_customers"),
    )