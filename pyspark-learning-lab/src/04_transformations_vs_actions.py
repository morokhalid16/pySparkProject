# /pyspark-learning-lab/pyspark-learning-lab/src/04_transformations_vs_actions.py

from pyspark.sql import SparkSession

# Create a Spark session
spark = SparkSession.builder \
    .appName("Transformations vs Actions") \
    .getOrCreate()

# Create a sample DataFrame
data = [("Alice", 1), ("Bob", 2), ("Cathy", 3)]
columns = ["Name", "Value"]
df = spark.createDataFrame(data, columns)

# Show the DataFrame
print("Initial DataFrame:")
df.show()

# Transformations
# Example of a transformation: adding a new column
df_transformed = df.withColumn("Value_Squared", df["Value"] ** 2)

print("DataFrame after transformation (adding Value_Squared):")
df_transformed.show()

# Actions
# Example of an action: counting the number of rows
row_count = df.count()
print(f"Number of rows in the original DataFrame: {row_count}")

# Example of an action: collecting data
collected_data = df.collect()
print("Collected data from the original DataFrame:")
for row in collected_data:
    print(row)

# Filtering as a transformation
df_filtered = df.filter(df["Value"] > 1)
print("DataFrame after filtering (Value > 1):")
df_filtered.show()

# GroupBy as a transformation
df_grouped = df.groupBy("Value").count()
print("Grouped DataFrame by Value:")
df_grouped.show()

# Stop the Spark session
spark.stop()

# Questions to reinforce learning:
# 1. What is the difference between transformations and actions in PySpark?
# 2. Can you give an example of a transformation and an action?
# 3. Why is it important to understand the difference between these two types of operations when working with large datasets in a distributed system?