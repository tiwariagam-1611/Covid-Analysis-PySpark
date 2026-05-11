from pyspark.sql import SparkSession
from pyspark.sql.functions import col, dense_rank
from pyspark.sql.window import Window

# Create Spark Session

spark = SparkSession.builder \
    .appName("Module5_Task11_Top5AffectedCountriesPerRegion") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("Spark Session Created")


# Load Dataset

country_df = spark.read.csv(
    "../data/country_wise_latest.csv",
    header=True,
    inferSchema=True
)

print("Dataset Loaded Successfully")


# Define Window Specification

window_spec = Window.partitionBy(
    "WHO Region"
).orderBy(
    col("Confirmed").desc()
)


# Rank Countries Based on Confirmed Cases

ranked_df = country_df.withColumn(
    "Rank",
    dense_rank().over(window_spec)
)


# Get Top 5 Countries Per WHO Region

top5_df = ranked_df.filter(
    col("Rank") <= 5
).select(
    "WHO Region",
    "Country/Region",
    "Confirmed",
    "Rank"
).orderBy(
    "WHO Region",
    "Rank"
)


# Show Result

print("\nTop 5 Most Affected Countries Per WHO Region")

top5_df.show(100, truncate=False)


# Stop Spark Session

spark.stop()

print("Spark Session Stopped")

import os
os._exit(0)