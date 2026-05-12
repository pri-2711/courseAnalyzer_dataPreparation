from pyspark.sql import SparkSession
import pyspark.sql.functions as F

def main():
    spark = SparkSession.builder \
        .appName("Job D: Join Courses and Reviews") \
        .getOrCreate()

    # ----------------------------
    # LOAD DATA
    # ----------------------------
    courses = spark.read.option("header", "true").csv(
        "hdfs://namenode:9000/data/processed/courses/"
    )

    reviews = spark.read.option("header", "true").csv(
        "hdfs://namenode:9000/data/processed/reviews/"
    )

    # ----------------------------
    # CAST TYPES
    # ----------------------------
    courses = courses.withColumn("rating", F.col("rating").cast("float"))

    reviews = reviews.withColumn("rating", F.col("rating").cast("float"))

    # ----------------------------
    # AGGREGATE REVIEWS (by platform)
    # ----------------------------
    review_agg = reviews.groupBy("platform").agg(
        F.count("*").alias("review_count"),
        F.avg("rating").alias("avg_review_rating")
    )

    # ----------------------------
    # JOIN (on platform)
    # ----------------------------
    joined = courses.join(review_agg, on="platform", how="left")

    # ----------------------------
    # FINAL OUTPUT
    # ----------------------------
    final_df = joined.select(
        "platform",
        "source_file",
        "course_title",
        "rating",
        "price",
        "num_subscribers",
        "num_reviews",
        "review_count",
        "avg_review_rating"
    )

    final_df = final_df.fillna({
        "review_count": 0,
        "avg_review_rating": 0.0
    })

    # ----------------------------
    # WRITE
    # ----------------------------
    final_df.write.mode("overwrite").option("header", "true").csv(
        "hdfs://namenode:9000/data/final/courses_with_reviews/joined/"
    )

    spark.stop()


if __name__ == "__main__":
    main()