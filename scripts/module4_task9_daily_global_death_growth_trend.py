from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lag, round, when
from pyspark.sql.window import Window

# Create Spark Session

spark = SparkSession.builder \
    .appName("Module4_Task9_DailyGlobalDeathGrowthTrend") \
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


# Define Window Specification

window_spec = Window.orderBy("Date")


# Get Previous Day Deaths

death_growth_df = day_wise_df.withColumn(
    "Previous_Day_Deaths",
    lag("New deaths").over(window_spec)
)


# Calculate Death Growth Percentage Safely

death_growth_df = death_growth_df.withColumn(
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


# Select Required Columns

result_df = death_growth_df.select(
    "Date",
    "New deaths",
    "Previous_Day_Deaths",
    "Death_Growth_Percentage"
)


# Show Result

print("\nDaily Global Death Growth Trend")

result_df.show(50, truncate=False)


# Stop Spark Session

spark.stop()

print("Spark Session Stopped")

import os
os._exit(0)