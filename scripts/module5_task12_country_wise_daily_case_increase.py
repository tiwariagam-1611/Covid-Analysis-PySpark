from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lag
from pyspark.sql.window import Window

# Create Spark Session

spark = SparkSession.builder \
    .appName("Module5_Task12_CountryWiseDailyCaseIncrease") \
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


# Define Window Specification

window_spec = Window.partitionBy(
    "Country/Region"
).orderBy(
    "Date"
)


# Get Previous Day Confirmed Cases

daily_increase_df = full_grouped_df.withColumn(
    "Previous_Day_Confirmed",
    lag("Confirmed").over(window_spec)
)


# Calculate Daily Case Increase

daily_increase_df = daily_increase_df.withColumn(
    "Daily_Case_Increase",
    col("Confirmed") - col("Previous_Day_Confirmed")
)


# Select Required Columns

result_df = daily_increase_df.select(
    "Country/Region",
    "Date",
    "Confirmed",
    "Previous_Day_Confirmed",
    "Daily_Case_Increase"
)


# Show Result

print("\nCountry Wise Daily Case Increase")

result_df.show(100, truncate=False)


# Stop Spark Session

spark.stop()

print("Spark Session Stopped")

import os
os._exit(0)