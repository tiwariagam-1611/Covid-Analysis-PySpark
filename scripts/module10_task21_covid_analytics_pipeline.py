from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    when,
    sum,
    round
)

# Create Spark Session

spark = SparkSession.builder \
    .appName("Module10_Task21_CovidAnalyticsPipeline") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("Spark Session Created")


# Load Datasets

full_grouped_df = spark.read.csv(
    "../data/full_grouped.csv",
    header=True,
    inferSchema=True
)

covid_clean_df = spark.read.csv(
    "../data/covid_19_clean_complete.csv",
    header=True,
    inferSchema=True
)

country_df = spark.read.csv(
    "../data/country_wise_latest.csv",
    header=True,
    inferSchema=True
)

day_wise_df = spark.read.csv(
    "../data/day_wise.csv",
    header=True,
    inferSchema=True
)

worldometer_df = spark.read.csv(
    "../data/worldometer_data.csv",
    header=True,
    inferSchema=True
)

print("All Datasets Loaded Successfully")


# Handle Missing Values

covid_clean_df = covid_clean_df.fillna({
    "Province/State": "Unknown"
})

print("\nMissing Values Handled")


# Standardize Country Names

country_df = country_df.withColumn(
    "Country/Region",

    when(col("Country/Region") == "US", "USA")

    .when(
        col("Country/Region") == "Korea, South",
        "South Korea"
    )

    .otherwise(col("Country/Region"))
)

worldometer_df = worldometer_df.withColumn(
    "Country/Region",

    when(col("Country/Region") == "US", "USA")

    .when(
        col("Country/Region") == "Korea, South",
        "South Korea"
    )

    .otherwise(col("Country/Region"))
)

print("\nCountry Names Standardized")


# Remove Duplicate Records

full_grouped_df = full_grouped_df.dropDuplicates(
    ["Country/Region", "Date"]
)

print("\nDuplicate Records Removed")


# Top Countries Report

top_countries_df = country_df.select(
    "Country/Region",
    "Confirmed",
    "Deaths",
    "Recovered",
    "Active"
).orderBy(
    col("Confirmed").desc()
)

print("\nTop Countries Report")

top_countries_df.show(20, truncate=False)


# WHO Region Summary

region_summary_df = full_grouped_df.groupBy(
    "WHO Region"
).agg(
    sum("Confirmed").alias("Total_Confirmed"),
    sum("Deaths").alias("Total_Deaths"),
    sum("Recovered").alias("Total_Recovered")
)

print("\nWHO Region Summary")

region_summary_df.show(truncate=False)


# Mortality Report

mortality_df = country_df.withColumn(
    "Death_Rate",
    round(
        (
            col("Deaths") /
            col("Confirmed")
        ) * 100,
        2
    )
)

print("\nMortality Report")

mortality_df.select(
    "Country/Region",
    "Confirmed",
    "Deaths",
    "Death_Rate"
).show(20, truncate=False)


# Recovery Report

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

print("\nRecovery Report")

recovery_df.select(
    "Country/Region",
    "Confirmed",
    "Recovered",
    "Recovery_Rate"
).show(20, truncate=False)


# Join Datasets

joined_df = country_df.join(
    worldometer_df,
    on="Country/Region",
    how="inner"
)

print("\nJoined Dataset")

joined_df.show(20, truncate=False)


# Daily Trend Report

daily_trend_df = day_wise_df.select(
    "Date",
    "Confirmed",
    "Deaths",
    "Recovered",
    "Active",
    "New cases",
    "New deaths"
)

print("\nDaily Trend Report")

daily_trend_df.show(20, truncate=False)


# Severity Category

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

print("\nSeverity Category Report")

severity_df.select(
    "Country/Region",
    "Confirmed",
    "Severity_Category"
).show(50, truncate=False)


# Stop Spark Session

spark.stop()

print("Spark Session Stopped")

import os
os._exit(0)