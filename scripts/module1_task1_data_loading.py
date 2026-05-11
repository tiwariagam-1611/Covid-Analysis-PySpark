from pyspark.sql import SparkSession

# -----------------------------------------
# CREATE SPARK SESSION
# -----------------------------------------

spark = SparkSession.builder \
    .appName("COVID19 Analytics Project") \
    .getOrCreate()

print("Spark Session Created Successfully")


# -----------------------------------------
# DATASET PATHS
# -----------------------------------------

full_grouped_path = "data/full_grouped.csv"

covid_clean_path = "data/covid_19_clean_complete.csv"

country_latest_path = "data/country_wise_latest.csv"

day_wise_path = "data/day_wise.csv"

usa_county_path = "data/usa_county_wise.csv"

worldometer_path = "data/worldometer_data.csv"


# -----------------------------------------
# LOAD CSV FILES
# -----------------------------------------

full_grouped_df = spark.read.csv(
    full_grouped_path,
    header=True,
    inferSchema=True
)

covid_clean_df = spark.read.csv(
    covid_clean_path,
    header=True,
    inferSchema=True
)

country_latest_df = spark.read.csv(
    country_latest_path,
    header=True,
    inferSchema=True
)

day_wise_df = spark.read.csv(
    day_wise_path,
    header=True,
    inferSchema=True
)

usa_county_df = spark.read.csv(
    usa_county_path,
    header=True,
    inferSchema=True
)

worldometer_df = spark.read.csv(
    worldometer_path,
    header=True,
    inferSchema=True
)

print("All datasets loaded successfully")


# -----------------------------------------
# PRINT SCHEMAS
# -----------------------------------------

print("\n========== FULL GROUPED SCHEMA ==========")
full_grouped_df.printSchema()

print("\n========== COVID CLEAN SCHEMA ==========")
covid_clean_df.printSchema()

print("\n========== COUNTRY LATEST SCHEMA ==========")
country_latest_df.printSchema()

print("\n========== DAY WISE SCHEMA ==========")
day_wise_df.printSchema()

print("\n========== USA COUNTY SCHEMA ==========")
usa_county_df.printSchema()

print("\n========== WORLDOMETER SCHEMA ==========")
worldometer_df.printSchema()


# -----------------------------------------
# COUNT ROWS
# -----------------------------------------

print("\n========== ROW COUNTS ==========")

print("full_grouped rows:", full_grouped_df.count())

print("covid_clean rows:", covid_clean_df.count())

print("country_latest rows:", country_latest_df.count())

print("day_wise rows:", day_wise_df.count())

print("usa_county rows:", usa_county_df.count())

print("worldometer rows:", worldometer_df.count())


# -----------------------------------------
# SHOW SAMPLE DATA
# -----------------------------------------

print("\n========== FULL GROUPED SAMPLE ==========")
full_grouped_df.show(5)

print("\n========== COVID CLEAN SAMPLE ==========")
covid_clean_df.show(5)

print("\n========== COUNTRY LATEST SAMPLE ==========")
country_latest_df.show(5)


# -----------------------------------------
# STOP SPARK SESSION
# -----------------------------------------

spark.stop()

print("Spark Session Stopped")