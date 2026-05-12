from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import FloatType

def main():
    spark = SparkSession.builder \
        .appName("Job B: Clean Reviews") \
        .getOrCreate()

    # Read HDFS reviews
    df = spark.read \
        .option("header", True) \
        .option("inferSchema", True) \
        .option("multiLine", True) \
        .option("escape", "\"") \
        .option("quote", "\"") \
        .option("delimiter", ",")\
        .csv("hdfs://namenode:9000/data/raw/reviews/")
    # Add source file
    df = df.withColumn("source_file", F.input_file_name())

    # Platform detection
    df = df.withColumn(
        "platform",
        F.when(F.lower(F.col("source_file")).contains("udemy"), "udemy")
         .when(F.lower(F.col("source_file")).contains("coursera"), "coursera")
         .when(F.lower(F.col("source_file")).contains("edx"), "edx")
         .otherwise("unknown")
    )

    # Detect text column (case-insensitive)
    text_col = None
    for c in df.columns:
        if any(x in c.lower() for x in ["review", "comment", "text", "content"]):
            text_col = c
            break

    if not text_col:
        raise Exception("No valid text column found in dataset")

    # Use detected column
    df = df.withColumn("review_original", F.col(text_col))

    # ---------------- CLEANING ----------------
    cleaned = F.lower(F.col("review_original"))
    cleaned = F.regexp_replace(cleaned, "<[^>]*>", "")
    cleaned = F.regexp_replace(cleaned, "[^a-z ]", "")
    cleaned = F.regexp_replace(cleaned, " +", " ")
    cleaned = F.trim(cleaned)

    df = df.withColumn("review_clean", cleaned)

    # ✅ FIX: Use 'Score' column for rating
    if "Score" in df.columns:
        df = df.withColumn("rating", F.col("Score").cast(FloatType()))
    else:
        df = df.withColumn("rating", F.lit(0.0))

    df = df.fillna({"rating": 0.0})

    # Remove empty reviews (optional but good)
    df = df.filter(F.col("review_clean") != "")

    # Final selection
    df = df.select(
        "platform",
        "source_file",
        "review_original",
        "review_clean",
        "rating"
    )

    # Write output
    df.write.mode("overwrite") \
        .option("header", True) \
        .csv("hdfs://namenode:9000/data/processed/reviews/")

    spark.stop()


if __name__ == "__main__":
    main()