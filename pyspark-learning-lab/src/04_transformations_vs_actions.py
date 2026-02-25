# /pyspark-learning-lab/src/04_transformations_vs_actions.py

from pyspark.sql import SparkSession

# Create a Spark session
spark = SparkSession.builder \
    .appName("Transformations vs Actions - Employees") \
    .getOrCreate()

# Create a sample DataFrame (your schema)
data = [
    (1, "Leo", 45, "Support", 104831),
    (2, "Frank", 37, "Support", 146650),
    (3, "Eve", 31, "Finance", 68060)
]

columns = ["Id", "Name", "Age", "Department", "Salary"]

df = spark.createDataFrame(data, columns)

# Show the DataFrame (Action)
print("Initial DataFrame:")
df.show()

# -------------------------
# TRANSFORMATIONS
# -------------------------

# 1️⃣ Add a new column (Salary after 10% bonus)
df_with_bonus = df.withColumn("Salary_With_Bonus", df["Salary"] * 1.10)

print("DataFrame after transformation (adding Salary_With_Bonus):")
df_with_bonus.show()

# 2️⃣ Filter employees older than 35
df_filtered = df.filter(df["Age"] > 35)

print("DataFrame after filtering (Age > 35):")
df_filtered.show()

# 3️⃣ Group by Department and count employees
df_grouped = df.groupBy("Department").count()

print("Grouped DataFrame by Department:")
df_grouped.show()

# -------------------------
# ACTIONS
# -------------------------

# 1️⃣ Count number of rows
row_count = df.count()
print(f"Number of rows in the DataFrame: {row_count}")

# 2️⃣ Collect data to driver
collected_data = df.collect()

print("Collected data from the DataFrame:")
for row in collected_data:
    print(row)

# 3️⃣ Show triggers execution (also an action)
print("Showing DataFrame triggers computation:")
df.show()

# Stop the Spark session
spark.stop()