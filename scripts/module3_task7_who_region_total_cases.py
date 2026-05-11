from pyspark.sql import SparkSession
from pyspark.sql.functions import sum

# Create Spark Session

spark = SparkSession.builder \
    .appName("Module3_Task7_WHORegionTotalCases") \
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


# WHO Region Wise Aggregation

who_region_df = full_grouped_df.groupBy(
    "WHO Region"
).agg(
    sum("Confirmed").alias("Total_Confirmed"),
    sum("Deaths").alias("Total_Deaths"),
    sum("Recovered").alias("Total_Recovered")
)


# Show Result

print("\nWHO Region Wise Total Cases")

who_region_df.show(truncate=False)


# Stop Spark Session

spark.stop()

print("Spark Session Stopped")

import os
os._exit(0)