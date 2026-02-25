# This file demonstrates how to create a DataFrame in PySpark, including examples of creating DataFrames from existing data and RDDs.

from pyspark.sql import SparkSession

# Initialize a Spark session
spark = SparkSession.builder \
    .appName("DataFrame Creation Lab") \
    .getOrCreate()

# Example 1: Creating a DataFrame from a list of tuples
data = [("Alice", 1), ("Bob", 2), ("Cathy", 3)]
columns = ["Name", "Id"]
df_from_tuples = spark.createDataFrame(data, schema=columns)

# Show the DataFrame
print("DataFrame from tuples:")
df_from_tuples.show()

# Example 2: Creating a DataFrame from a CSV file
csv_file_path = "../data/sample_data.csv"
df_from_csv = spark.read.csv(csv_file_path, header=True, inferSchema=True)

# Show the DataFrame
print("DataFrame from CSV:")
df_from_csv.show()

# Example 3: Creating a DataFrame from an RDD
rdd = spark.sparkContext.parallelize(data)
df_from_rdd = rdd.toDF(columns)

# Show the DataFrame
print("DataFrame from RDD:")
df_from_rdd.show()

# Stop the Spark session
spark.stop()