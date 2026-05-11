from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when

# Create Spark Session

spark = SparkSession.builder \
    .appName("Module9_Task20_CreateSeverityCategory") \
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


# Create Severity Category

severity_df = country_df.withColumn(
    "Severity_Category",

    when(col("Confirmed") < 10000, "Low")

    .when(
        (col("Confirmed") >= 10000) &
        (col("Confirmed") < 100000),
        "Medium"
    )

    .when(
        (col("Confirmed") >= 100000) &
        (col("Confirmed") < 1000000),
        "High"
    )

    .otherwise("Critical")
)


# Select Required Columns

result_df = severity_df.select(
    "Country/Region",
    "Confirmed",
    "Severity_Category"
).orderBy(
    col("Confirmed").desc()
)


# Show Result

print("\nCOVID Severity Category")

result_df.show(100, truncate=False)


# Stop Spark Session

spark.stop()

print("Spark Session Stopped")

import os
os._exit(0)