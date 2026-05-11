from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Create Spark Session

spark = SparkSession.builder \
    .appName("Module4_Task8_DailyGlobalNewCasesTrend") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("Spark Session Created")


# Load Dataset

day_wise_df = spark.read.csv(
    "../data/day_wise.csv",
    header=True,
    inferSchema=True
)

print("Dataset Loaded Successfully")


# Select Required Columns

new_cases_df = day_wise_df.select(
    "Date",
    "New cases"
).orderBy(
    col("Date")
)


# Show Result

print("\nDaily Global New Cases Trend")

new_cases_df.show(50, truncate=False)


# Stop Spark Session

spark.stop()

print("Spark Session Stopped")

import os
os._exit(0)