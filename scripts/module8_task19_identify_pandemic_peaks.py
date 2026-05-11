from pyspark.sql import SparkSession
from pyspark.sql.functions import col, max

# Create Spark Session

spark = SparkSession.builder \
    .appName("Module8_Task19_IdentifyPandemicPeaks") \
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


# Maximum New Cases

max_cases = day_wise_df.agg(
    max("New cases").alias("Max_New_Cases")
).collect()[0]["Max_New_Cases"]


# Date with Maximum New Cases

peak_cases_df = day_wise_df.filter(
    col("New cases") == max_cases
).select(
    "Date",
    "New cases"
)


# Maximum New Deaths

max_deaths = day_wise_df.agg(
    max("New deaths").alias("Max_New_Deaths")
).collect()[0]["Max_New_Deaths"]


# Date with Maximum New Deaths

peak_deaths_df = day_wise_df.filter(
    col("New deaths") == max_deaths
).select(
    "Date",
    "New deaths"
)


# Show Results

print("\nPandemic Peak - New Cases")

peak_cases_df.show(truncate=False)


print("\nPandemic Peak - New Deaths")

peak_deaths_df.show(truncate=False)


# Stop Spark Session

spark.stop()

print("Spark Session Stopped")

import os
os._exit(0)