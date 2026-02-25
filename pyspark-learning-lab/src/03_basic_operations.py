# Basic DataFrame Operations in PySpark

from pyspark.sql import SparkSession

# Create a Spark session
spark = SparkSession.builder \
    .appName("Basic Operations Lab") \
    .getOrCreate()

# Read a CSV file into a DataFrame
df = spark.read.csv("data/sample_data.csv", header=True, inferSchema=True)

# Show the first few rows of the DataFrame
print("Displaying the first few rows of the DataFrame:")
df.show()

# Select specific columns
print("Selecting specific columns:")
selected_columns = df.select("column1", "column2")  # Replace with actual column names
selected_columns.show()

# Filter rows based on a condition
print("Filtering rows where column1 > 100:")
filtered_df = df.filter(df.column1 > 100)  # Replace with actual column name
filtered_df.show()

# Group by a column and aggregate
print("Grouping by column2 and counting:")
grouped_df = df.groupBy("column2").count()  # Replace with actual column name
grouped_df.show()

# Stop the Spark session
spark.stop()

# Comparison with Pandas
# Note: This section is for reference and should not be executed in PySpark.
"""
import pandas as pd

# Load the same CSV file using Pandas
df_pandas = pd.read_csv("data/sample_data.csv")

# Show the first few rows
print("Pandas DataFrame:")
print(df_pandas.head())

# Select specific columns
print("Pandas selected columns:")
print(df_pandas[["column1", "column2"]])  # Replace with actual column names

# Filter rows
print("Pandas filtered rows:")
print(df_pandas[df_pandas["column1"] > 100])  # Replace with actual column name

# Group by and count
print("Pandas grouped by column2 and counted:")
print(df_pandas.groupby("column2").size())  # Replace with actual column name
""" 

# Questions to reinforce learning:
# 1. What is the purpose of the Spark session in PySpark?
# 2. How does the `show()` function differ from the `head()` function in Pandas?
# 3. Explain the difference between `select()` and `filter()` operations.
# 4. What is the significance of the `groupBy()` operation in data analysis?
# 5. How does PySpark handle large datasets compared to Pandas?