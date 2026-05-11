from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Create Spark Session

spark = SparkSession.builder \
    .appName("Module3_Task5_Top10ConfirmedCases") \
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


# Select Top 10 Countries by Confirmed Cases

top_confirmed_df = country_df.select(
    "Country/Region",
    "Confirmed"
).orderBy(
    col("Confirmed").desc()
).limit(10)


# Show Result

print("\nTop 10 Countries by Confirmed Cases")

top_confirmed_df.show(truncate=False)


# Stop Spark Session

spark.stop()

print("Spark Session Stopped")

import os
v1_pd = v1_df.toPandas()

os.makedirs("csv_outputs", exist_ok=True)

v1_pd.to_csv(
    "csv_outputs/task5_top_confirmed_cases.csv",
    index=False
)
os._exit(0)
