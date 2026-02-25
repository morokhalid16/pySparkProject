# Basic DataFrame Operations in PySpark

from pyspark.sql import SparkSession

# Create a Spark session
spark = SparkSession.builder \
    .appName("Basic Operations Lab - Employees") \
    .getOrCreate()

# Create sample data (instead of reading CSV)
data = [
    (1, "Leo", 45, "Support", 104831),
    (2, "Frank", 37, "Support", 146650),
    (3, "Eve", 31, "Finance", 68060)
]

columns = ["Id", "Name", "Age", "Department", "Salary"]

df = spark.createDataFrame(data, columns)

# Show the first few rows of the DataFrame
print("Displaying the first few rows of the DataFrame:")
df.show()

# Select specific columns
print("Selecting specific columns (Name, Age):")
selected_columns = df.select("Name", "Age")
selected_columns.show()

# Filter rows based on a condition
print("Filtering rows where Age > 35:")
filtered_df = df.filter(df["Age"] > 35)
filtered_df.show()

# Group by a column and aggregate
print("Grouping by Department and counting employees:")
grouped_df = df.groupBy("Department").count()
grouped_df.show()

# Example: Group by Department and calculate average salary
print("Grouping by Department and calculating average salary:")
avg_salary_df = df.groupBy("Department").avg("Salary")
avg_salary_df.show()

# Stop the Spark session
spark.stop()