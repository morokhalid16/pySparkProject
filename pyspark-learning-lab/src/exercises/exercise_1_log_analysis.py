from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Initialize Spark session
spark = SparkSession.builder \
    .appName("Log Analysis") \
    .getOrCreate()

# Read the log file into a DataFrame
log_df = spark.read.text("data/sample_logs.txt")

# Show the first few rows of the DataFrame
log_df.show(truncate=False)

# Example: Filter logs for a specific status code (e.g., 404)
filtered_logs = log_df.filter(col("value").contains("404"))
filtered_logs.show(truncate=False)

# Example: Group by status code and count occurrences
status_counts = log_df.groupBy("value").count()
status_counts.show(truncate=False)

# Stop the Spark session
spark.stop()