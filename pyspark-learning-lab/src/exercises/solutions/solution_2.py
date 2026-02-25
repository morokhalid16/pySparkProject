from pyspark.sql import SparkSession

# Create a Spark session
spark = SparkSession.builder \
    .appName("DataFrame Manipulation Exercise Solution") \
    .getOrCreate()

# Read the CSV file into a DataFrame
df = spark.read.csv("data/sample_data.csv", header=True, inferSchema=True)

# Show the first few rows of the DataFrame
df.show()

# Select specific columns
selected_columns = df.select("column1", "column2")
selected_columns.show()

# Filter the DataFrame based on a condition
filtered_df = df.filter(df["column3"] > 100)
filtered_df.show()

# Group by a column and aggregate
grouped_df = df.groupBy("column4").agg({"column5": "avg"})
grouped_df.show()

# Stop the Spark session
spark.stop()