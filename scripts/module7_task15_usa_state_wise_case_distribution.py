from pyspark.sql import SparkSession
from pyspark.sql.functions import count

# Create Spark Session

spark = SparkSession.builder \
    .appName("Module7_Task15_USAStateWiseCaseDistribution") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("Spark Session Created")


# Load Dataset

usa_county_df = spark.read.csv(
    "../data/usa_county_wise.csv",
    header=True,
    inferSchema=True
)

print("Dataset Loaded Successfully")


# Group by State and Count Counties

state_distribution_df = usa_county_df.groupBy(
    "Province_State"
).agg(
    count("Admin2").alias("Number_of_Counties")
).orderBy(
    "Number_of_Counties",
    ascending=False
)


# Show Result

print("\nUSA State Wise Case Distribution")

state_distribution_df.show(100, truncate=False)


# Stop Spark Session

spark.stop()

print("Spark Session Stopped")

import os
os._exit(0)