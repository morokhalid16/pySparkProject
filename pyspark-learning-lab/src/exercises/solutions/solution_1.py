# /pyspark-learning-lab/src/05_log_analysis_solution.py
# Solutions (COMMENTED OUT) for: Log Analysis Exercise

# from pyspark.sql import SparkSession
# from pyspark.sql.functions import col, regexp_extract, to_timestamp
#
# spark = SparkSession.builder \
#     .appName("Log Analysis - Solution") \
#     .getOrCreate()
#
# log_df = spark.read.text("pyspark-learning-lab/data/sample_logs.txt")
#
# # Q1) Build parsed_df with: timestamp, level, user_id, message
# parsed_df = log_df.select(
#     regexp_extract("value", r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})", 1).alias("timestamp"),
#     regexp_extract("value", r"\s(INFO|ERROR|WARN)\s", 1).alias("level"),
#     regexp_extract("value", r"user=(\d+)", 1).alias("user_id"),
#     regexp_extract("value", r'message="([^"]+)"', 1).alias("message")
# )
#
# # Q2) Show parsed_df
# parsed_df.show(truncate=False)
#
# # Q3) Filter ERROR logs
# error_df = parsed_df.filter(col("level") == "ERROR")
# error_df.show(truncate=False)
#
# # Q4) Count logs per level
# level_counts = parsed_df.groupBy("level").count()
# level_counts.show()
#
# # Q5) Count logs per user_id
# user_counts = parsed_df.groupBy("user_id").count()
# user_counts.show()
#
# # Q6) Filter message contains "Permission"
# permission_df = parsed_df.filter(col("message").contains("Permission"))
# permission_df.show(truncate=False)
#
# # Q7) Optional: convert timestamp string -> timestamp type
# parsed_df_ts = parsed_df.withColumn("timestamp", to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss"))
# parsed_df_ts.show(truncate=False)
#
# spark.stop()