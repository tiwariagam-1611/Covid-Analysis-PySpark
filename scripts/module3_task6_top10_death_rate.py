from pyspark.sql import SparkSession
from pyspark.sql.functions import col, round

# Create Spark Session

spark = SparkSession.builder \
    .appName("Module3_Task6_Top10DeathRate") \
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


# Calculate Death Rate

death_rate_df = country_df.withColumn(
    "Death_Rate",
    round(
        (col("Deaths") / col("Confirmed")) * 100,
        2
    )
)


# Select Top 10 Countries by Death Rate

top_death_rate_df = death_rate_df.select(
    "Country/Region",
    "Confirmed",
    "Deaths",
    "Death_Rate"
).orderBy(
    col("Death_Rate").desc()
).limit(10)


# Show Result

print("\nTop 10 Countries by Death Rate")

top_death_rate_df.show(truncate=False)


# Stop Spark Session

spark.stop()

print("Spark Session Stopped")

import os
os._exit(0)