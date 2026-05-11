from pyspark.sql import SparkSession

# Create Spark Session

spark = SparkSession.builder \
    .appName("Module2_Task4_RemoveDuplicates") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("Spark Session Created")


# Load Dataset

full_grouped_df = spark.read.csv(
    "../data/full_grouped.csv",
    header=True,
    inferSchema=True
)

print("Dataset Loaded Successfully")


# Count original rows

original_count = full_grouped_df.count()

print(f"\nOriginal Row Count: {original_count}")


# Remove duplicate rows

deduplicated_df = full_grouped_df.dropDuplicates(
    ["Country/Region", "Date"]
)


# Count rows after removing duplicates

new_count = deduplicated_df.count()

print(f"Row Count After Removing Duplicates: {new_count}")

print(f"Duplicates Removed: {original_count - new_count}")


# Show sample data

print("\nSample Data After Removing Duplicates")

deduplicated_df.show(10)


# Stop Spark Session

spark.stop()

print("Spark Session Stopped")