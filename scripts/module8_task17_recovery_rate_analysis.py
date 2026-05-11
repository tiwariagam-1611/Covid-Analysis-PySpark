from pyspark.sql import SparkSession
from pyspark.sql.functions import col, round

# Create Spark Session

spark = SparkSession.builder \
    .appName("Module8_Task17_RecoveryRateAnalysis") \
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


# Calculate Recovery Rate

recovery_df = country_df.withColumn(
    "Recovery_Rate",
    round(
        (
            col("Recovered") /
            col("Confirmed")
        ) * 100,
        2
    )
)


# Best Recovery Countries

best_recovery_df = recovery_df.select(
    "Country/Region",
    "Confirmed",
    "Recovered",
    "Recovery_Rate"
).orderBy(
    col("Recovery_Rate").desc()
)


# Worst Recovery Countries

worst_recovery_df = recovery_df.select(
    "Country/Region",
    "Confirmed",
    "Recovered",
    "Recovery_Rate"
).orderBy(
    col("Recovery_Rate").asc()
)


# Show Results

print("\nBest Recovery Countries")

best_recovery_df.show(20, truncate=False)


print("\nWorst Recovery Countries")

worst_recovery_df.show(20, truncate=False)


# Stop Spark Session

spark.stop()

print("Spark Session Stopped")

import os
os._exit(0)