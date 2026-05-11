COVID-19 Analytics Pipeline using PySpark

Project Overview

This project focuses on building an end-to-end analytics pipeline using PySpark to analyze global COVID-19 datasets. The project includes data ingestion, data cleaning, preprocessing, aggregations, time-series analysis, joins, window functions, feature engineering, and exporting analytical outputs for visualization dashboards.

The main goal is to transform raw COVID-19 datasets into meaningful business insights that can later be visualized using tools like Matplotlib.

Business Problem Statement

During the COVID-19 pandemic, organizations and governments required quick access to reliable analytics to answer questions such as:

Which countries were most affected?

Which WHO regions had the highest recovery rates?

When did global cases peak?

Which countries had high active case burdens?

How did population size affect infection rates?

Since the datasets come from multiple sources with different formats and granularities, a scalable data pipeline is needed to clean, standardize, process, and analyze the data efficiently.

Tech Stack

PySpark – Distributed data processing

Python – Scripting and visualization

Spark SQL – Analytical queries

Pandas – CSV exports

Matplotlib / Plotly – Data visualization

Parquet / CSV – Output storage

Datasets Used

full_grouped.csv – Daily country-level COVID trends

covid_19_clean_complete.csv – Historical location-level COVID data

country_wise_latest.csv – Latest country statistics

day_wise.csv – Global daily COVID trends

usa_county_wise.csv – US county-level statistics

worldometer_data.csv – Population and global COVID statistics

Dataset Source

[Kaggle COVID-19 Dataset](https://www.kaggle.com/datasets/imdevskp/corona-virus-report?utm_source=chatgpt.com)

Project Structure

covid-pyspark-project/

datasets/

outputs/

visualizations/

task1_load_data.py

task2_handle_missing_values.py

task3_standardize_country_names.py

task4_remove_duplicates.py

task5_top_confirmed_cases.py

task6_top_death_rate.py

task7_region_summary.py

task8_daily_cases_trend.py

task9_daily_death_growth.py

task10_monthly_growth.py

task11_top5_region_countries.py

task12_country_daily_increase.py

task13_compare_datasets.py

task14_population_vs_cases.py

task15_usa_state_distribution.py

task16_geo_case_clusters.py

task17_recovery_rate_analysis.py

task18_active_case_burden.py

task19_pandemic_peaks.py

task20_severity_category.py

task21_final_pipeline.py

README.md

Task Details

Task 1 – Load all CSV files into PySpark DataFrames

Load all datasets into Spark DataFrames using infer schema and header options. Print schemas and row counts for each dataset.

Concepts Used

spark.read.csv()

inferSchema

printSchema()

count()

Task 2 – Handle Missing Province/State Values

Find rows where Province/State is null in covid_19_clean_complete.csv. Replace missing values with “Unknown” and generate country-wise null count reports.

Concepts Used

isNull()

fillna()

filter()

Task 3 – Standardize Country Names

Standardize country names across datasets such as US vs USA and Korea vs South Korea to ensure consistency during joins and aggregations.

Concepts Used

when()

regexp_replace()

data cleaning

Task 4 – Remove Duplicate Daily Records

Check for duplicate records based on Country and Date combinations and remove duplicates.

Concepts Used

dropDuplicates()

Task 5 – Top 10 Countries by Confirmed Cases

Find the top 10 countries with the highest confirmed COVID-19 cases using country_wise_latest.csv.

Visualization

Bar Chart

Concepts Used

orderBy()

limit()

Task 6 – Top 10 Countries by Death Rate

Calculate death rates using the formula:

\text{Death Rate} = \frac{\text{Deaths}}{\text{Confirmed Cases}} \times 100

Find the top countries with the highest death rates.

Visualization

Horizontal Bar Chart

Task 7 – WHO Region-wise Total Cases

Group data by WHO regions and calculate total confirmed, deaths, and recovered cases.

Visualization

Pie Chart

Stacked Bar Chart

Concepts Used

groupBy()

agg()

Task 8 – Daily Global New Cases Trend

Analyze daily global new cases using day_wise.csv.

Visualization

Line Chart

Task 9 – Daily Global Death Growth Trend

Calculate daily death growth percentage using lag window functions.

Formula

\text{Death Growth Percentage} = \frac{\text{New Deaths}}{\text{Previous Day Deaths}} \times 100

Concepts Used

Window Functions

lag()

Visualization

Line Chart

Task 10 – Monthly COVID Case Growth

Extract month information and calculate monthly confirmed case totals.

Concepts Used

month()

groupBy()

Visualization

Monthly Trend Chart

Task 11 – Top 5 Most Affected Countries per WHO Region

Rank countries within each WHO region based on confirmed cases and return the top 5.

Concepts Used

Window.partitionBy()

dense_rank()

Visualization

Grouped Bar Chart

Task 12 – Country-wise Daily Case Increase

Calculate daily confirmed case increases for each country using window functions.

Formula

\text{Daily Increase} = \text{Today Confirmed} - \text{Yesterday Confirmed}

Concepts Used

lag()

partition window

Visualization

Trend Chart

Task 13 – Compare Latest Dataset Sources

Join country_wise_latest.csv and worldometer_data.csv to compare confirmed, deaths, and recovery statistics and identify mismatches.

Concepts Used

joins

calculated columns

Task 14 – Population vs Total Cases

Calculate infection rates based on population.

Formula

\text{Infection Rate} = \frac{\text{Total Cases}}{\text{Population}} \times 100

Visualization

Scatter Plot

Bar Chart

Task 15 – USA State-wise Case Distribution

Group county-level data by US states and calculate the number of counties reported per state.

Visualization

Bar Chart

US Map

Task 16 – Latitude-Longitude Based Case Clusters

Create a geo dataset containing latitude, longitude, and confirmed cases for geographical analysis.

Visualization

Geo Scatter Plot

Task 17 – Recovery Rate Analysis

Calculate recovery rates and identify best and worst recovery-performing countries.

Formula

\text{Recovery Rate} = \frac{\text{Recovered}}{\text{Confirmed}} \times 100

Visualization

Bar Chart

Task 18 – Active Case Burden Analysis

Identify countries where active cases are greater than recovered cases to determine high-risk regions.

Task 19 – Identify Pandemic Peaks

Find dates where global new cases and new deaths reached maximum values.

Visualization

Peak markers on trend charts

Task 20 – Create Severity Category

Categorize countries based on confirmed cases.

Low: Less than 10K

Medium: 10K to 100K

High: 100K to 1 Million

Critical: Greater than 1 Million

Concepts Used

when()

Visualization

Pie Chart

Task 21 – Final COVID Analytics Pipeline

Build a complete PySpark pipeline that:

Loads all datasets

Handles missing values

Standardizes columns

Joins datasets

Generates analytical reports

Exports outputs to CSV and Parquet formats

Prepares data for dashboards and visualizations

Outputs Generated

Cleaned datasets

Aggregated datasets

Analytical reports

CSV exports

Parquet files

Visualizations

Key Insights Generated

Countries with highest confirmed cases

Countries with highest death rates

WHO region recovery performance

Global pandemic peak dates

Countries with highest infection rates

High-risk active case countries

Learning Outcomes

Through this project, you will learn:

PySpark DataFrame operations

Data cleaning and preprocessing

Window functions

Aggregations and grouping

Join operations

Feature engineering

Time-series analysis

Data export techniques

Visualization preparation

Big data analytics workflows

Conclusion

This project provides hands-on experience in building a scalable data analytics pipeline using PySpark. It simulates real-world data engineering and analytics scenarios by processing multiple COVID-19 datasets and generating meaningful insights through distributed computing techniques.
