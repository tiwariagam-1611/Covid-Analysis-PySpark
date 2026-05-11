from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when

# Create Spark Session

spark = SparkSession.builder \
    .appName("Module2_Task3_StandardizeCountry") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("Spark Session Created")


# Load Datasets

full_grouped_df = spark.read.csv(
    "../data/full_grouped.csv",
    header=True,
    inferSchema=True
)

country_latest_df = spark.read.csv(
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


# Function to standardize country names

def standardize_country(df, column_name):

    return df.withColumn(
        column_name,

        when(col(column_name) == "US", "USA")

        .when(col(column_name) == "Korea, South", "South Korea")

        .when(col(column_name) == "UK", "United Kingdom")

        .otherwise(col(column_name))
    )


# Apply standardization

full_grouped_df = standardize_country(
    full_grouped_df,
    "Country/Region"
)

country_latest_df = standardize_country(
    country_latest_df,
    "Country/Region"
)

worldometer_df = standardize_country(
    worldometer_df,
    "Country/Region"
)

print("\nCountry Names Standardized Successfully")


# Show sample output

print("\nFull Grouped Dataset")

full_grouped_df.select("Country/Region").show(20, False)


print("\nCountry Wise Latest Dataset")

country_latest_df.select("Country/Region").show(20, False)


print("\nWorldometer Dataset")

worldometer_df.select("Country/Region").show(20, False)


# Stop Spark Session

spark.stop()

print("Spark Session Stopped")