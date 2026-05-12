from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pymongo import MongoClient

def main():
    spark = SparkSession.builder \
        .appName("Safe Course Loader") \
        .getOrCreate()

    df = spark.read.option("header", True).csv(
        "hdfs://namenode:9000/data/raw/courses/"
    )

    print("TOTAL RAW ROWS:", df.count())

    # Add platform
    df = df.withColumn("source_file", F.input_file_name())

    df = df.withColumn(
        "platform",
        F.when(F.lower(F.col("source_file")).contains("udemy"), "udemy")
         .when(F.lower(F.col("source_file")).contains("coursera"), "coursera")
         .when(F.lower(F.col("source_file")).contains("edx"), "edx")
         .otherwise("unknown")
    )

    # DO NOT DROP ANYTHING
    # DO NOT MAP ANYTHING

    print("FINAL ROWS (before Mongo):", df.count())

    # ---------------- MONGO ----------------
    client = MongoClient("mongodb://mongodb:27017/")
    db = client["course_analysis"]
    collection = db["courses_raw"]

    collection.drop()

    batch = []
    for row in df.toLocalIterator():
        batch.append(row.asDict())

        if len(batch) >= 500:
            collection.insert_many(batch)
            batch = []

    if batch:
        collection.insert_many(batch)

    print("Inserted ALL RAW data into Mongo ✅")

    client.close()
    spark.stop()


if __name__ == "__main__":
    main()