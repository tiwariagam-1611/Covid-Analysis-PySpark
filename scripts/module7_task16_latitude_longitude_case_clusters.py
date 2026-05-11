from pyspark.sql import SparkSession

# Create Spark Session

spark = SparkSession.builder \
    .appName("Module7_Task16_LatitudeLongitudeCaseClusters") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("Spark Session Created")


# Load Dataset

covid_df = spark.read.csv(
    "../data/covid_19_clean_complete.csv",
    header=True,
    inferSchema=True
)

print("Dataset Loaded Successfully")


# Select Required Columns

cluster_df = covid_df.select(
    "Country/Region",
    "Province/State",
    "Lat",
    "Long",
    "Confirmed"
)


# Show Result

print("\nLatitude Longitude Based Case Clusters")

cluster_df.show(100, truncate=False)


# Stop Spark Session

spark.stop()

print("Spark Session Stopped")

import os
os._exit(0)