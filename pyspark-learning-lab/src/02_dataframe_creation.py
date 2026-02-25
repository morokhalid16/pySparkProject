# DataFrame Creation Lab

import os
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# create Spark session (local[*] and explicit UI port)
spark = SparkSession.builder \
    .appName("02_dataframe_creation") \
    .master("local[*]") \
    .config("spark.ui.port", "4040") \
    .getOrCreate()
# -----------------------------------
# Example 1: DataFrame from tuples
# -----------------------------------

data = [
    (1, "Leo", 45, "Support", 104831),
    (2, "Frank", 37, "Support", 146650),
    (3, "Eve", 31, "Finance", 68060)
]

columns = ["Id", "Name", "Age", "Department", "Salary"]

df_from_tuples = spark.createDataFrame(data, schema=columns)

print("DataFrame created from tuples:")
df_from_tuples.show()

# -----------------------------------
# Example 2: DataFrame from CSV
# -----------------------------------
# If you have a real CSV file, use this structure:

csv_file_path = "pyspark-learning-lab/data/sample_data.csv"  

df_from_csv = spark.read.csv(
    csv_file_path,
    header=True,
    inferSchema=True
)

print("DataFrame created from CSV:")
df_from_csv.show()

# Expected CSV format:
# Id,Name,Age,Department,Salary
# 1,Leo,45,Support,104831
# 2,Frank,37,Support,146650
# 3,Eve,31,Finance,68060

# -----------------------------------
# Example 3: DataFrame from RDD
# -----------------------------------

rdd = spark.sparkContext.parallelize(data)

df_from_rdd = rdd.toDF(columns)

print("DataFrame created from RDD:")
df_from_rdd.show()


ui_url = spark.sparkContext.uiWebUrl
print("Spark UI URL:", ui_url or "http://localhost:4040")
print("Spark UI will stay available for 5 minutes...")
time.sleep(50000)


# -----------------------------------
# Stop Spark session
# -----------------------------------

spark.stop()