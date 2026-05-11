from pyspark.sql import SparkSession
from pyspark.sql.functions import col, abs

# Create Spark Session

spark = SparkSession.builder \
    .appName("Module6_Task13_CompareLatestDatasetSources") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("Spark Session Created")


# Load Datasets

country_df = spark.read.csv(
    "../data/country_wise_latest.csv",
    header=True,
    inferSchema=True
)

worldometer_df = spark.read.csv(
    "../data/worldometer_data.csv",
    header=True,
    inferSchema=True
)

print("Datasets Loaded Successfully")


# Select Required Columns

country_selected_df = country_df.select(
    col("Country/Region").alias("Country"),
    col("Confirmed").alias("Country_Confirmed"),
    col("Deaths").alias("Country_Deaths"),
    col("Recovered").alias("Country_Recovered")
)

worldometer_selected_df = worldometer_df.select(
    col("Country/Region").alias("Country"),
    col("TotalCases").alias("Worldometer_Confirmed"),
    col("TotalDeaths").alias("Worldometer_Deaths"),
    col("TotalRecovered").alias("Worldometer_Recovered")
)


# Join Datasets

joined_df = country_selected_df.join(
    worldometer_selected_df,
    on="Country",
    how="inner"
)


# Calculate Differences

comparison_df = joined_df.withColumn(
    "Confirmed_Difference",
    abs(
        col("Country_Confirmed") -
        col("Worldometer_Confirmed")
    )
).withColumn(
    "Death_Difference",
    abs(
        col("Country_Deaths") -
        col("Worldometer_Deaths")
    )
).withColumn(
    "Recovery_Difference",
    abs(
        col("Country_Recovered") -
        col("Worldometer_Recovered")
    )
)


# Show Result

print("\nDataset Comparison Result")

comparison_df.select(
    "Country",
    "Country_Confirmed",
    "Worldometer_Confirmed",
    "Confirmed_Difference",
    "Country_Deaths",
    "Worldometer_Deaths",
    "Death_Difference",
    "Country_Recovered",
    "Worldometer_Recovered",
    "Recovery_Difference"
).show(100, truncate=False)


# Stop Spark Session

spark.stop()

print("Spark Session Stopped")

import os
os._exit(0)