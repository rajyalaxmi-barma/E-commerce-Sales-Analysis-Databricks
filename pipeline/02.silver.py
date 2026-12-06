from pyspark import pipelines as dp
from pyspark.sql.functions import (
    col, trim, regexp_replace, initcap, upper, when, expr,
    coalesce, concat_ws, lit
)

# ---------- TABLE 1: clean the text ----------
@dp.table(name="silver_orders_cleaned",
          comment="Trimmed and standardized text")
def silver_orders_cleaned():
    df = spark.readStream.table("bronze_orders")

    text_cols = ["order_id", "customer_id", "customer_name", "city",
                 "product_name", "category", "payment_mode", "order_status"]
    for c in text_cols:
        df = df.withColumn(c, regexp_replace(trim(col(c)), r"\s+", " "))

    return (
        df
        .withColumn("customer_name", initcap(col("customer_name")))
        .withColumn("city", initcap(col("city")))
        .withColumn("product_name", initcap(col("product_name")))
        .withColumn("category", initcap(col("category")))
        .withColumn("payment_mode", upper(col("payment_mode")))
        .withColumn("order_status", initcap(col("order_status")))
    )

# ---------- TABLE 2: blanks to NULL, fix types, remove duplicates ----------
@dp.table(name="silver_orders_typed",
          comment="Blanks to NULL, typed columns, duplicates removed")
def silver_orders_typed():
    df = spark.readStream.table("silver_orders_cleaned")

    all_cols = ["order_id", "order_date", "customer_id", "customer_name",
                "city", "product_name", "category", "quantity",
                "unit_price", "payment_mode", "order_status"]

    for c in all_cols:
        df = df.withColumn(c, when(trim(col(c)) == "", None).otherwise(col(c)))

    df = df.withColumn(
        "order_date",
        coalesce(
            expr("try_to_timestamp(order_date, 'yyyy-MM-dd')"),
            expr("try_to_timestamp(order_date, 'dd/MM/yyyy')")
        ).cast("date")
    )
    df = df.withColumn("quantity", expr("try_cast(quantity AS INT)"))
    df = df.withColumn("unit_price", expr("try_cast(unit_price AS DECIMAL(12,2))"))
    df = df.withColumn(
        "order_amount",
        (col("quantity").cast("decimal(12,2)") * col("unit_price")).cast("decimal(18,2)")
    )

    # remove rows that are exact copies of each other
    return df.dropDuplicates(all_cols)

# ---------- TABLE 3: apply rules R1 to R6 ----------
VALID_STATUS = ["Delivered", "Shipped", "Pending",
                "Cancelled", "Returned", "Processing"]

@dp.table(name="silver_orders_validated",
          comment="Every row with a rejection_reason (NULL means valid)")
def silver_orders_validated():
    df = spark.readStream.table("silver_orders_typed")

    reason = concat_ws(
        "; ",
        when(col("order_id").isNull(), lit("R1: order_id missing")),
        when(col("order_date").isNull(), lit("R2: invalid order_date")),
        when(col("quantity").isNull() | (col("quantity") <= 0),
             lit("R3: quantity must be > 0")),
        when(col("unit_price").isNull() | (col("unit_price") <= 0),
             lit("R4: unit_price must be > 0")),
        when(col("customer_id").isNull() | col("product_name").isNull()
             | col("category").isNull() | col("city").isNull()
             | col("payment_mode").isNull(),
             lit("R5: required field missing")),
        when(col("order_status").isNull()
             | (~col("order_status").isin(VALID_STATUS)),
             lit("R6: invalid order_status")),
    )

    return df.withColumn(
        "rejection_reason",
        when(reason == "", None).otherwise(reason)
    )

# ---------- TABLE 4: good rows ----------
@dp.table(name="silver_orders", comment="Valid orders")
def silver_orders():
    return (
        spark.readStream.table("silver_orders_validated")
        .filter(col("rejection_reason").isNull())
        .drop("rejection_reason")
    )

# ---------- TABLE 5: bad rows ----------
@dp.table(name="silver_orders_rejected", comment="Rejected orders with reasons")
def silver_orders_rejected():
    return (
        spark.readStream.table("silver_orders_validated")
        .filter(col("rejection_reason").isNotNull())
    )