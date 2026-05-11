from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Create Spark Session

spark = SparkSession.builder \
    .appName("Module8_Task18_ActiveCaseBurdenAnalysis") \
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


# Find High Risk Countries

high_risk_df = country_df.filter(
    col("Active") > col("Recovered")
).select(
    "Country/Region",
    "Confirmed",
    "Active",
    "Recovered",
    "Deaths"
).orderBy(
    col("Active").desc()
)


# Show Result

print("\nHigh Risk Countries")

high_risk_df.show(100, truncate=False)


# Stop Spark Session

spark.stop()

print("Spark Session Stopped")

import os
os._exit(0)