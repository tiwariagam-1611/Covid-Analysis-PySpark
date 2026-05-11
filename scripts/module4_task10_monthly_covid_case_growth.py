from pyspark.sql import SparkSession
from pyspark.sql.functions import month, sum

# Create Spark Session

spark = SparkSession.builder \
    .appName("Module4_Task10_MonthlyCovidCaseGrowth") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("Spark Session Created")


# Load Dataset

full_grouped_df = spark.read.csv(
    "../data/full_grouped.csv",
    header=True,
    inferSchema=True
)

print("Dataset Loaded Successfully")


# Extract Month and Aggregate Confirmed Cases

monthly_growth_df = full_grouped_df.withColumn(
    "Month",
    month("Date")
).groupBy(
    "Month"
).agg(
    sum("Confirmed").alias("Total_Confirmed_Cases")
).orderBy(
    "Month"
)


# Show Result

print("\nMonthly COVID Case Growth")

monthly_growth_df.show(truncate=False)


# Stop Spark Session

spark.stop()

print("Spark Session Stopped")

import os
os._exit(0)