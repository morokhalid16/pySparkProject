# PySpark Learning Lab Guide

## Introduction to PySpark
PySpark is the Python API for Apache Spark, an open-source distributed computing system that provides an interface for programming entire clusters with implicit data parallelism and fault tolerance. This lab will guide you through the basics of PySpark, focusing on DataFrame creation, manipulation, and the differences between transformations and actions.

## Lab Structure
This lab is structured into several parts:

1. **Introduction to PySpark**: Understand what PySpark is and its architecture.
2. **DataFrame Creation**: Learn how to create DataFrames from various data sources.
3. **Basic Operations**: Explore fundamental DataFrame operations such as `show`, `select`, `filter`, and `groupBy`.
4. **Transformations vs Actions**: Differentiate between transformations and actions in PySpark.
5. **Pandas Comparison**: Compare PySpark operations with equivalent Pandas operations to understand distributed processing.
6. **Exercises**: Apply your knowledge through practical exercises.

## Getting Started
1. **Setup**: Ensure you have the required packages installed. You can find the list of dependencies in the `requirements.txt` file.
2. **Data Files**: Familiarize yourself with the data files located in the `data` directory:
   - `sample_data.csv`: Used for DataFrame creation and manipulation.
   - `sample_logs.txt`: Contains log data for analysis exercises.

## Part 1: Introduction to PySpark
- Read `src/01_introduction.py` to learn about PySpark's purpose and architecture.

## Part 2: DataFrame Creation
- Follow the instructions in `src/02_dataframe_creation.py` to create DataFrames from existing data and RDDs.

## Part 3: Basic Operations
- Explore `src/03_basic_operations.py` to practice using `show`, `select`, `filter`, and `groupBy` operations on DataFrames.

## Part 4: Transformations vs Actions
- Understand the difference between transformations and actions by reviewing `src/04_transformations_vs_actions.py`.

## Part 5: Pandas Comparison
- Compare PySpark operations with Pandas by examining `src/05_pandas_comparison.py`.

## Exercises
### Exercise 1: Log Analysis
- Navigate to `src/exercises/exercise_1_log_analysis.py` to analyze the log file. Use filtering and aggregation techniques to extract insights.

### Exercise 2: Data Manipulation
- Work on `src/exercises/exercise_2_data_manipulation.py` to manipulate a DataFrame. Practice various operations to reinforce your learning.

## Questions for Reflection
1. What are the key differences between transformations and actions in PySpark?
2. How does PySpark handle data distribution compared to Pandas?
3. What are some advantages of using PySpark for large datasets?
4. Can you identify scenarios where using PySpark would be more beneficial than using Pandas?

## Conclusion
By completing this lab, you should have a solid understanding of how to create and manipulate DataFrames in PySpark, as well as the fundamental differences between PySpark and Pandas. Happy learning!