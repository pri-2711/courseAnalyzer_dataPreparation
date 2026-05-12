from pyspark.sql import SparkSession
import pyspark.sql.functions as F

def main():
    spark = SparkSession.builder \
        .appName("Job E: Prepare Reviews for Mongo") \
        .getOrCreate()

    # ----------------------------
    # LOAD CLEAN REVIEWS
    # ----------------------------
    df = spark.read.option("header", True).csv(
        "hdfs://namenode:9000/data/processed/reviews/"
    )

    # ----------------------------
    # CLEAN (light filtering only)
    # ----------------------------
    df = df.select("platform", "review_clean", "rating")

    df = df.filter(F.col("review_clean").isNotNull())
    df = df.filter(F.col("review_clean") != "")

    # Optional: remove very tiny reviews
    df = df.filter(F.length("review_clean") > 20)

    # ----------------------------
    # WRITE FOR MONGO (JSON )
    # ----------------------------
    df.write.mode("overwrite").json(
        "hdfs://namenode:9000/data/processed/reviews_mongo_ready/"
    )

    spark.stop()


if __name__ == "__main__":
    main()