from pyspark.sql import SparkSession
from pyspark.sql.functions import col, round

# Create Spark Session

spark = SparkSession.builder \
    .appName("Module6_Task14_PopulationVsTotalCases") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("Spark Session Created")


# Load Dataset

worldometer_df = spark.read.csv(
    "../data/worldometer_data.csv",
    header=True,
    inferSchema=True
)

print("Dataset Loaded Successfully")


# Calculate Infection Rate

infection_rate_df = worldometer_df.withColumn(
    "Infection_Rate",
    round(
        (
            col("TotalCases") /
            col("Population")
        ) * 100,
        2
    )
)


# Select Top Countries by Infection Rate

top_infection_df = infection_rate_df.select(
    "Country/Region",
    "Population",
    "TotalCases",
    "Infection_Rate"
).orderBy(
    col("Infection_Rate").desc()
)


# Show Result

print("\nPopulation vs Total Cases")

top_infection_df.show(100, truncate=False)


# Stop Spark Session

spark.stop()

print("Spark Session Stopped")

import os
os._exit(0)