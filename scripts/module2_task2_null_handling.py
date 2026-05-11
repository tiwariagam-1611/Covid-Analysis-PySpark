from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Create Spark Session

spark = SparkSession.builder \
    .appName("Module2_Task2_NullHandling") \
    .getOrCreate()

print("Spark Session Created")


# Load Dataset

covid_df = spark.read.csv(
    "../data/covid_19_clean_complete.csv",
    header=True,
    inferSchema=True
)

print("Dataset Loaded Successfully")


# Find NULL values in Province/State

null_df = covid_df.filter(
    col("Province/State").isNull()
)

print("\nRows with NULL Province/State")

null_df.show(10)


# Country-wise NULL count report

null_count_df = null_df.groupBy("Country/Region") \
    .count() \
    .orderBy(col("count").desc())

print("\nCountry-wise NULL Count Report")

null_count_df.show()


# Replace NULL values with Unknown

cleaned_df = covid_df.fillna({
    "Province/State": "Unknown"
})

print("\nAfter Replacing NULL Values")

cleaned_df.show(10)


# Verify NULL values removed

remaining_nulls = cleaned_df.filter(
    col("Province/State").isNull()
).count()

print(f"\nRemaining NULL values: {remaining_nulls}")


# Stop Spark Session

spark.stop()

print("Spark Session Stopped")