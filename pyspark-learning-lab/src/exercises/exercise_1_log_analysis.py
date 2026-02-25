# /pyspark-learning-lab/src/05_log_analysis_exercise.py
# Exercise: Log Analysis (your log format)

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# 1) Create Spark session
spark = SparkSession.builder \
    .appName("Log Analysis - Exercise") \
    .getOrCreate()

# 2) Read the log file into a DataFrame (raw text)
log_df = spark.read.text("pyspark-learning-lab/data/sample_logs.txt")

print("Raw logs:")
log_df.show(truncate=False)

# Your logs look like:
# 2026-01-30 06:36:54 ERROR user=512 message="Resource not found #1"
# 2026-02-20 03:09:12 INFO  user=1528 message="Permission denied #2"
#
# =========================
# QUESTIONS / TODOs
# =========================

# Q1) Create a new DataFrame `parsed_df` with these columns:
#     - timestamp (string or timestamp type)
#     - level (INFO / WARN / ERROR)
#     - user_id (number or string)
#     - message (string, without the quotes)
#
# TODO: Build parsed_df from log_df
# parsed_df = ...

# Q2) Show `parsed_df` (truncate=False) to verify the extraction.
# TODO: parsed_df.show(truncate=False)

# Q3) Filter only ERROR logs into `error_df` and display them.
# TODO: error_df = ...
# TODO: error_df.show(truncate=False)

# Q4) Count how many logs per level (INFO/WARN/ERROR).
#     Output columns: level, count
# TODO: level_counts = ...
# TODO: level_counts.show()

# Q5) Find how many logs per user_id.
#     Output columns: user_id, count
# TODO: user_counts = ...
# TODO: user_counts.show()

# Q6) Filter logs where message contains "Permission" (case-sensitive is fine).
# TODO: permission_df = ...
# TODO: permission_df.show(truncate=False)

# Q7) (Optional) Convert timestamp string into a real timestamp column.
# TODO: parsed_df_ts = ...

# Stop Spark session
spark.stop()