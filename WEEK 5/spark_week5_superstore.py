"""
Celebal Technologies - Week 5 Assessment
Name: Yaksh Yadav
Dataset: Sample - Superstore.csv (real retail sales dataset)
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, avg, count, sum as _sum, min as _min, max as _max, mean,
    to_date
)

spark = SparkSession.builder.appName("CelebalWeek5_YakshYadav_Superstore").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# Using the "messy" version (has a few duplicates + nulls injected) to properly
# demonstrate cleaning steps, since the original Superstore file has no nulls/dupes.
df = spark.read.csv(
    "Superstore_messy.csv",
    header=True,
    inferSchema=True,
    multiLine=True,
    escape='"'
)

print("\n================ BASIC INFO ================")
print("Total rows:", df.count())
df.printSchema()

# ---------------- Q3: Remove duplicates based on Order ID + Order Date ----------------
print("\n================ Q3: Remove Duplicates (Order ID, Order Date) ================")
df_no_dup = df.dropDuplicates(["Order ID", "Order Date"])
print("Rows before:", df.count(), "| Rows after dropDuplicates:", df_no_dup.count())

# ---------------- Q4: Filter Region='West', avg Sales by Category ----------------
print("\n================ Q4: West Region - Avg Sales by Category ================")
df_west_avg = df.filter(col("Region") == "West") \
                 .groupBy("Category") \
                 .agg(avg("Sales").alias("avg_sales"))
df_west_avg.show()

# ---------------- Q5: na.drop() vs na.fill() - fill nulls in Ship Mode ----------------
print("\n================ Q5: Fill nulls in Ship Mode with 'Unknown' ================")
print("Nulls in Ship Mode before:", df.filter(col("Ship Mode").isNull()).count())
df_filled = df.na.fill({"Ship Mode": "Unknown"})
print("Nulls in Ship Mode after fill:", df_filled.filter(col("Ship Mode").isNull()).count())

# ---------------- Q6: Count of records per City, only City count > 100 ----------------
print("\n================ Q6: Cities with more than 100 records ================")
df_city_count = df.groupBy("City") \
                   .agg(count("*").alias("total_records")) \
                   .filter(col("total_records") > 100) \
                   .orderBy(col("total_records").desc())
df_city_count.show()

# ---------------- Q8: Filter Quantity between 1-5 AND Segment='Consumer' ----------------
print("\n================ Q8: Quantity between 1-5 AND Segment='Consumer' ================")
df_q8 = df.filter((col("Quantity") >= 1) & (col("Quantity") <= 5) & (col("Segment") == "Consumer"))
print("Matching rows:", df_q8.count())
df_q8.select("Order ID", "Quantity", "Segment").show(5)

# ---------------- Q10: Cast Order Date to DateType, rename to order_date ----------------
print("\n================ Q10: Cast & Rename Order Date -> order_date ================")
df_casted = df.withColumn("order_date", to_date(col("Order Date"), "M/d/yyyy")).drop("Order Date")
df_casted.select("order_date").show(5)
df_casted.printSchema()

# ---------------- Q12: Remove rows where Customer Name null OR City empty ----------------
print("\n================ Q12: Remove null Customer Name OR empty City ================")
print("Rows before:", df.count())
df_q12 = df.filter(col("Customer Name").isNotNull() & (col("City") != ""))
print("Rows after:", df_q12.count())

# ---------------- Q13: min, max, mean of Sales using .agg() ----------------
print("\n================ Q13: Min, Max, Mean of Sales ================")
df_stats = df.agg(
    _min("Sales").alias("min_sales"),
    _max("Sales").alias("max_sales"),
    mean("Sales").alias("avg_sales")
)
df_stats.show()

# ---------------- Q15: Final Pipeline ----------------
print("\n================ Q15: Final Pipeline - Total Revenue by Region ================")
df_step1 = df.dropDuplicates()                      # remove full duplicate rows
df_step2 = df_step1.na.fill({"Sales": 0})            # fill null Sales with 0
df_final = df_step2.groupBy("Region") \
                    .agg(_sum("Sales").alias("total_revenue")) \
                    .orderBy(col("total_revenue").desc())
df_final.show()

spark.stop()
