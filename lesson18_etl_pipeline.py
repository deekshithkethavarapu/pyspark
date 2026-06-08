
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, upper, when

def extract(spark):
    """Extract raw data"""
    raw_data = [
        (1, "Alice", "Engineering", 75000, "Delhi"),
        (2, "Bob", "Marketing", 50000, "Mumbai"),
        (3, "Carol", "Engineering", 90000, "Bangalore")
    ]
    columns = ["emp_id", "name", "department", "salary", "city"]
    return spark.createDataFrame(raw_data, columns)

def transform(df):
    """Transform data"""
    return df \
        .withColumn("name", trim(col("name"))) \
        .withColumn("department", upper(col("department"))) \
        .withColumn("salary_band",
            when(col("salary") >= 80000, "High")
            .when(col("salary") >= 60000, "Medium")
            .otherwise("Low")
        )

def load(df, path):
    """Save data"""
    df.write.mode("overwrite").parquet(path)
    print(f"✅ Saved to {path}")
