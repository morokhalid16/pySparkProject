# This file compares PySpark operations with equivalent Pandas operations.

from pyspark.sql import SparkSession
import pandas as pd

# Initialize Spark session
spark = SparkSession.builder \
    .appName("Pandas Comparison Lab") \
    .getOrCreate()

# Load CSV data into a PySpark DataFrame
spark_df = spark.read.csv("../data/sample_data.csv", header=True, inferSchema=True)

# Load CSV data into a Pandas DataFrame
pandas_df = pd.read_csv("../data/sample_data.csv")

# Show the first few rows of both DataFrames
print("PySpark DataFrame:")
spark_df.show()

print("Pandas DataFrame:")
print(pandas_df.head())

# Select specific columns
spark_selected = spark_df.select("column1", "column2")
pandas_selected = pandas_df[["column1", "column2"]]

# Show selected columns
print("Selected columns in PySpark DataFrame:")
spark_selected.show()

print("Selected columns in Pandas DataFrame:")
print(pandas_selected)

# Filter rows where a specific condition is met
spark_filtered = spark_df.filter(spark_df["column3"] > 100)
pandas_filtered = pandas_df[pandas_df["column3"] > 100]

# Show filtered results
print("Filtered PySpark DataFrame:")
spark_filtered.show()

print("Filtered Pandas DataFrame:")
print(pandas_filtered)

# Group by a column and count occurrences
spark_grouped = spark_df.groupBy("column4").count()
pandas_grouped = pandas_df.groupby("column4").size().reset_index(name='count')

# Show grouped results
print("Grouped PySpark DataFrame:")
spark_grouped.show()

print("Grouped Pandas DataFrame:")
print(pandas_grouped)

# Stop the Spark session
spark.stop()

# Questions to reinforce learning:
# 1. What are the main differences in syntax between PySpark and Pandas for DataFrame operations?
# 2. How does PySpark handle large datasets compared to Pandas?
# 3. What are transformations and actions in PySpark, and how do they differ from operations in Pandas?