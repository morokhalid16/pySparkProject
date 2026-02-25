from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Create a Spark session
spark = SparkSession.builder \
    .appName("DataFrame Manipulation Exercise") \
    .getOrCreate()

# Step 1: Read a CSV file into a DataFrame
df = spark.read.csv("data/sample_data.csv", header=True, inferSchema=True)

# Step 2: Show the DataFrame
print("Initial DataFrame:")
df.show()

# Step 3: Select specific columns
selected_columns = df.select("column1", "column2")
print("Selected Columns:")
selected_columns.show()

# Step 4: Filter the DataFrame
filtered_df = df.filter(col("column3") > 100)
print("Filtered DataFrame (column3 > 100):")
filtered_df.show()

# Step 5: Group by a column and aggregate
grouped_df = df.groupBy("column4").count()
print("Grouped DataFrame by column4 with counts:")
grouped_df.show()

# Exercise Questions:
# 1. What is the purpose of the `header=True` parameter when reading the CSV file?
# 2. How does the `filter` operation differ from the `select` operation?
# 3. What does the `groupBy` operation do, and how can it be useful in data analysis?
# 4. Compare the performance of these operations in PySpark with equivalent operations in Pandas. What are the key differences?
# 5. Why is it important to understand the difference between transformations and actions in Spark?

# Stop the Spark session
spark.stop()