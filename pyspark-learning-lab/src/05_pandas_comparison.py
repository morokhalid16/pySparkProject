# This file compares PySpark operations with equivalent Pandas operations
from pyspark.sql import SparkSession
import pandas as pd
from io import StringIO

# Initialize Spark session
spark = SparkSession.builder \
    .appName("Pandas Comparison Lab") \
    .getOrCreate()

# --- Your sample data (inline CSV) ---
csv_data = """Id,Name,Age,Department,Salary
1,Leo,45,Support,104831
2,Frank,37,Support,146650
3,Eve,31,Finance,68060
"""

# Load CSV data into a Pandas DataFrame (from string)
pandas_df = pd.read_csv(StringIO(csv_data))

# Load CSV data into a PySpark DataFrame (convert from Pandas)
spark_df = spark.createDataFrame(pandas_df)

# Show the first few rows of both DataFrames
print("PySpark DataFrame:")
spark_df.show()

print("Pandas DataFrame:")
print(pandas_df.head())

# Select specific columns
spark_selected = spark_df.select("Name", "Age")
pandas_selected = pandas_df[["Name", "Age"]]

print("Selected columns in PySpark DataFrame:")
spark_selected.show()

print("Selected columns in Pandas DataFrame:")
print(pandas_selected)

# Filter rows where a specific condition is met (Age > 35)
spark_filtered = spark_df.filter(spark_df["Age"] > 35)
pandas_filtered = pandas_df[pandas_df["Age"] > 35]

print("Filtered PySpark DataFrame (Age > 35):")
spark_filtered.show()

print("Filtered Pandas DataFrame (Age > 35):")
print(pandas_filtered)

# Group by a column and count occurrences (Department)
spark_grouped = spark_df.groupBy("Department").count()
pandas_grouped = pandas_df.groupby("Department").size().reset_index(name="count")

print("Grouped PySpark DataFrame (count by Department):")
spark_grouped.show()

print("Grouped Pandas DataFrame (count by Department):")
print(pandas_grouped)

# (Optional) Group by Department and compute average salary
spark_avg_salary = spark_df.groupBy("Department").avg("Salary")
pandas_avg_salary = pandas_df.groupby("Department")["Salary"].mean().reset_index(name="avg_salary")

print("Avg Salary by Department (PySpark):")
spark_avg_salary.show()

print("Avg Salary by Department (Pandas):")
print(pandas_avg_salary)

# Stop the Spark session
spark.stop()