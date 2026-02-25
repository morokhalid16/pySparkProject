from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Create a Spark session
spark = SparkSession.builder \
    .appName("Log Analysis") \
    .getOrCreate()

# Read the log file into a DataFrame
log_df = spark.read.text("data/sample_logs.txt")

# Show the first few rows of the DataFrame
log_df.show(truncate=False)

# Assuming the log file has a structure where each line is a log entry
# Let's filter the logs for a specific condition, e.g., errors
error_logs = log_df.filter(col("value").contains("ERROR"))

# Show the filtered error logs
error_logs.show(truncate=False)

# Count the number of error logs
error_count = error_logs.count()
print(f"Total number of error logs: {error_count}")

# Group by a specific field if applicable (assuming logs have a timestamp or similar)
# For example, if logs have a timestamp and we want to count errors per day
# This is a placeholder for actual grouping logic based on the log structure
# error_counts_by_day = error_logs.groupBy("date_field").count()
# error_counts_by_day.show()

# Stop the Spark session
spark.stop()