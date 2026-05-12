from pyspark.sql import SparkSession
import pyspark.sql.functions as F

def main():
    spark = SparkSession.builder \
        .appName("Job C: Clean Labeled Data") \
        .getOrCreate()

    df = spark.read \
    .option("header", True) \
    .option("inferSchema", True) \
    .option("multiLine", True) \
    .option("escape", "\"") \
    .option("quote", "\"") \
    .csv("hdfs://namenode:9000/data/raw/labeled/")
    # Detect text column
    text_candidates = ["text", "review", "content", "sentence", "comments"]
    text_col = None
    for c in df.columns:
        if any(x in c.lower() for x in ["text", "review", "content", "sentence", "comment"]):
            text_col = c
            break

    if not text_col:
        raise Exception("No text column found")

    df = df.withColumn("text_raw", F.col(text_col))

    # Detect label column
    label_candidates = ["label", "sentiment", "score", "rating"]
    label_col = None
    for c in df.columns:
        if any(x in c.lower() for x in ["label", "sentiment", "score", "rating"]):
            label_col = c
            break

    if not label_col:
        raise Exception("No label column found")

    df = df.withColumn("label_raw", F.col(label_col))

    # Normalize label
    df = df.withColumn("label_str", F.lower(F.col("label_raw").cast("string")))

    df = df.withColumn(
    "label",
    F.when(F.col("label_str").isin("positive", "pos", "1", "5"), 2)
     .when(F.col("label_str").isin("neutral", "neu", "3"), 1)
     .when(F.col("label_str").isin("negative", "neg", "-1", "0"), 0)
     .otherwise(None)
)

    df = df.filter(F.col("label").isNotNull())
    df = df.filter(F.col("text_raw").isNotNull())

    # Clean text (NO NLP LIBRARIES)
    cleaned = F.lower(F.col("text_raw"))
    cleaned = F.regexp_replace(cleaned, "<[^>]*>", "")
    cleaned = F.regexp_replace(cleaned, "[^a-z ]", "")
    cleaned = F.regexp_replace(cleaned, " +", " ")
    cleaned = F.trim(cleaned)

    df = df.withColumn("text_clean", cleaned)

    # Remove duplicates
    df = df.dropDuplicates(["text_clean"])

    # Train-test split
    df = df.withColumn(
        "split",
        F.when(F.rand(seed=42) < 0.8, "train").otherwise("test")
    )

    df = df.select("text_clean", "label", "split")

    # Write to HDFS
    df.write.mode("overwrite") \
        .option("header", True) \
        .csv("hdfs://namenode:9000/data/processed/labeled/")

    spark.stop()

if __name__ == "__main__":
    main()