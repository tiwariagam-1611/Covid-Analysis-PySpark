from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    when,
    round,
    sum,
    dense_rank,
    month,
    lag
)
from pyspark.sql.window import Window

import pandas as pd
import matplotlib.pyplot as plt
import os


# Create charts folder

os.makedirs("charts", exist_ok=True)


# Create Spark Session

spark = SparkSession.builder \
    .appName("COVID19_All_Visualizations") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("Spark Session Created")


# Load Datasets

country_df = spark.read.csv(
    "../data/country_wise_latest.csv",
    header=True,
    inferSchema=True
)

full_grouped_df = spark.read.csv(
    "../data/full_grouped.csv",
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

usa_county_df = spark.read.csv(
    "../data/usa_county_wise.csv",
    header=True,
    inferSchema=True
)

covid_clean_df = spark.read.csv(
    "../data/covid_19_clean_complete.csv",
    header=True,
    inferSchema=True
)

print("Datasets Loaded Successfully")


# Task 5 Visualization
# Top 10 Countries by Confirmed Cases

v1_df = country_df.select(
    "Country/Region",
    "Confirmed"
).orderBy(
    col("Confirmed").desc()
).limit(10)

v1_pd = v1_df.toPandas()

plt.figure(figsize=(12, 6))

plt.bar(
    v1_pd["Country/Region"],
    v1_pd["Confirmed"]
)

plt.xticks(rotation=45)

plt.title("Top 10 Countries by Confirmed Cases")
plt.xlabel("Country")
plt.ylabel("Confirmed Cases")

plt.tight_layout()

plt.savefig("charts/task5_top_confirmed_cases.png")

plt.close()


# Task 6 Visualization
# Top 10 Countries by Death Rate

v2_df = country_df.withColumn(
    "Death_Rate",
    round(
        (col("Deaths") / col("Confirmed")) * 100,
        2
    )
)

v2_df = v2_df.select(
    "Country/Region",
    "Death_Rate"
).orderBy(
    col("Death_Rate").desc()
).limit(10)

v2_pd = v2_df.toPandas()

plt.figure(figsize=(12, 6))

plt.barh(
    v2_pd["Country/Region"],
    v2_pd["Death_Rate"]
)

plt.title("Top 10 Countries by Death Rate")
plt.xlabel("Death Rate")
plt.ylabel("Country")

plt.tight_layout()

plt.savefig("charts/task6_top_death_rate.png")

plt.close()


# Task 7 Visualization
# WHO Region Wise Total Cases

v3_df = full_grouped_df.groupBy(
    "WHO Region"
).agg(
    sum("Confirmed").alias("Total_Confirmed"),
    sum("Deaths").alias("Total_Deaths"),
    sum("Recovered").alias("Total_Recovered")
)

v3_pd = v3_df.toPandas()

plt.figure(figsize=(10, 6))

x = range(len(v3_pd))

plt.bar(x, v3_pd["Total_Confirmed"])

plt.xticks(x, v3_pd["WHO Region"], rotation=45)

plt.title("WHO Region Wise Total Cases")
plt.xlabel("WHO Region")
plt.ylabel("Total Confirmed Cases")

plt.tight_layout()

plt.savefig("charts/task7_who_region_cases.png")

plt.close()


# Task 8 Visualization
# Daily Global New Cases Trend

v4_df = day_wise_df.select(
    "Date",
    "New cases"
)

v4_pd = v4_df.toPandas()

plt.figure(figsize=(14, 6))

plt.plot(
    v4_pd["Date"],
    v4_pd["New cases"]
)

plt.xticks(rotation=45)

plt.title("Daily Global New Cases Trend")
plt.xlabel("Date")
plt.ylabel("New Cases")

plt.tight_layout()

plt.savefig("charts/task8_daily_new_cases_trend.png")

plt.close()


# Task 9 Visualization
# Daily Global Death Growth Trend

window_spec = Window.orderBy("Date")

v5_df = day_wise_df.withColumn(
    "Previous_Day_Deaths",
    lag("New deaths").over(window_spec)
)

v5_df = v5_df.withColumn(
    "Death_Growth_Percentage",

    when(
        col("Previous_Day_Deaths") == 0,
        None
    ).otherwise(
        round(
            (
                col("New deaths") /
                col("Previous_Day_Deaths")
            ) * 100,
            2
        )
    )
)

v5_pd = v5_df.select(
    "Date",
    "Death_Growth_Percentage"
).toPandas()

plt.figure(figsize=(14, 6))

plt.plot(
    v5_pd["Date"],
    v5_pd["Death_Growth_Percentage"]
)

plt.xticks(rotation=45)

plt.title("Daily Global Death Growth Trend")
plt.xlabel("Date")
plt.ylabel("Death Growth Percentage")

plt.tight_layout()

plt.savefig("charts/task9_daily_death_growth.png")

plt.close()


# Task 10 Visualization
# Monthly COVID Case Growth

monthly_df = full_grouped_df.withColumn(
    "Month",
    month("Date")
).groupBy(
    "Month"
).agg(
    sum("Confirmed").alias("Total_Confirmed")
).orderBy("Month")

monthly_pd = monthly_df.toPandas()

plt.figure(figsize=(10, 5))

plt.plot(
    monthly_pd["Month"],
    monthly_pd["Total_Confirmed"]
)

plt.title("Monthly COVID Case Growth")
plt.xlabel("Month")
plt.ylabel("Confirmed Cases")

plt.tight_layout()

plt.savefig("charts/task10_monthly_case_growth.png")

plt.close()


# Task 11 Visualization
# Top 5 Most Affected Countries Per WHO Region

window_spec = Window.partitionBy(
    "WHO Region"
).orderBy(
    col("Confirmed").desc()
)

v6_df = country_df.withColumn(
    "Rank",
    dense_rank().over(window_spec)
)

v6_df = v6_df.filter(
    col("Rank") <= 5
)

v6_pd = v6_df.select(
    "Country/Region",
    "Confirmed"
).toPandas()

plt.figure(figsize=(14, 6))

plt.bar(
    v6_pd["Country/Region"],
    v6_pd["Confirmed"]
)

plt.xticks(rotation=90)

plt.title("Top 5 Most Affected Countries Per WHO Region")
plt.xlabel("Country")
plt.ylabel("Confirmed Cases")

plt.tight_layout()

plt.savefig("charts/task11_top5_affected_countries.png")

plt.close()


# Task 12 Visualization
# Country Wise Daily Case Increase

window_spec = Window.partitionBy(
    "Country/Region"
).orderBy("Date")

v11_df = full_grouped_df.withColumn(
    "Previous_Day_Confirmed",
    lag("Confirmed").over(window_spec)
)

v11_df = v11_df.withColumn(
    "Daily_Case_Increase",
    col("Confirmed") - col("Previous_Day_Confirmed")
)

v11_df = v11_df.filter(
    col("Country/Region") == "India"
)

v11_pd = v11_df.select(
    "Date",
    "Daily_Case_Increase"
).toPandas()

plt.figure(figsize=(14, 6))

plt.plot(
    v11_pd["Date"],
    v11_pd["Daily_Case_Increase"]
)

plt.xticks(rotation=45)

plt.title("India Daily Case Increase Trend")
plt.xlabel("Date")
plt.ylabel("Daily Case Increase")

plt.tight_layout()

plt.savefig("charts/task12_daily_case_increase.png")

plt.close()


# Task 14 Visualization
# Population vs Total Cases

v7_df = worldometer_df.select(
    "Population",
    "TotalCases"
)

v7_pd = v7_df.toPandas()

plt.figure(figsize=(10, 6))

plt.scatter(
    v7_pd["Population"],
    v7_pd["TotalCases"]
)

plt.title("Population vs Total Cases")
plt.xlabel("Population")
plt.ylabel("Total Cases")

plt.tight_layout()

plt.savefig("charts/task14_population_vs_cases.png")

plt.close()


# Task 15 Visualization
# USA State Wise Case Distribution

v12_df = usa_county_df.groupBy(
    "Province_State"
).count().orderBy(
    col("count").desc()
).limit(10)

v12_pd = v12_df.toPandas()

plt.figure(figsize=(14, 6))

plt.bar(
    v12_pd["Province_State"],
    v12_pd["count"]
)

plt.xticks(rotation=45)

plt.title("Top USA States by County Reports")
plt.xlabel("State")
plt.ylabel("County Count")

plt.tight_layout()

plt.savefig("charts/task15_usa_state_distribution.png")

plt.close()


# Task 16 Visualization
# Latitude Longitude Case Clusters

v13_df = covid_clean_df.select(
    "Lat",
    "Long",
    "Confirmed"
)

v13_pd = v13_df.toPandas()

plt.figure(figsize=(10, 6))

plt.scatter(
    v13_pd["Long"],
    v13_pd["Lat"],
    s=10
)

plt.title("Latitude Longitude COVID Case Clusters")
plt.xlabel("Longitude")
plt.ylabel("Latitude")

plt.tight_layout()

plt.savefig("charts/task16_geo_clusters.png")

plt.close()


# Task 17 Visualization
# Recovery Rate Analysis

v8_df = country_df.withColumn(
    "Recovery_Rate",
    round(
        (col("Recovered") / col("Confirmed")) * 100,
        2
    )
)

v8_df = v8_df.select(
    "Country/Region",
    "Recovery_Rate"
).orderBy(
    col("Recovery_Rate").desc()
).limit(10)

v8_pd = v8_df.toPandas()

plt.figure(figsize=(12, 6))

plt.bar(
    v8_pd["Country/Region"],
    v8_pd["Recovery_Rate"]
)

plt.xticks(rotation=45)

plt.title("Top Countries by Recovery Rate")
plt.xlabel("Country")
plt.ylabel("Recovery Rate")

plt.tight_layout()

plt.savefig("charts/task17_recovery_rate.png")

plt.close()


# Task 19 Visualization
# Pandemic Peaks

v9_pd = day_wise_df.select(
    "Date",
    "New cases"
).toPandas()

peak_value = v9_pd["New cases"].max()

peak_row = v9_pd[
    v9_pd["New cases"] == peak_value
]

plt.figure(figsize=(14, 6))

plt.plot(
    v9_pd["Date"],
    v9_pd["New cases"]
)

plt.scatter(
    peak_row["Date"],
    peak_row["New cases"]
)

plt.xticks(rotation=45)

plt.title("Pandemic Peak - New Cases")
plt.xlabel("Date")
plt.ylabel("New Cases")

plt.tight_layout()

plt.savefig("charts/task19_pandemic_peak.png")

plt.close()


# Task 20 Visualization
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

severity_group_df = severity_df.groupBy(
    "Severity_Category"
).count()

v10_pd = severity_group_df.toPandas()

plt.figure(figsize=(8, 8))

plt.pie(
    v10_pd["count"],
    labels=v10_pd["Severity_Category"],
    autopct='%1.1f%%'
)

plt.title("COVID Severity Categories")

plt.savefig("charts/task20_severity_category.png")

plt.close()


print("All Visualizations Generated Successfully")


# Stop Spark Session

spark.stop()

print("Spark Session Stopped")

os._exit(0)