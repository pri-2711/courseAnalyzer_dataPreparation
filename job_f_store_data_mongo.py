from pyspark.sql import SparkSession
from pymongo import MongoClient

def main():
    spark = SparkSession.builder \
        .appName("Job F: Store Reviews to MongoDB (Streaming)") \
        .getOrCreate()

    # ----------------------------
    # LOAD DATA FROM HDFS
    # ----------------------------
    df = spark.read.option("header", True).csv(
        "hdfs://namenode:9000/data/processed/reviews/"
    )

    df = df.select("platform", "review_clean", "rating") \
           .dropna(subset=["review_clean"])

    # Optional: reduce partitions
    df = df.coalesce(2)

    # ----------------------------
    # CONNECT TO MONGO (FIXED)
    # ----------------------------
    client = MongoClient("mongodb://mongodb:27017/")
    db = client["course_analysis"]
    collection = db["reviews_clean"]

    collection.drop()
    print("Dropped existing collection: reviews_clean")

    # ----------------------------
    # STREAM INSERT (BATCHED)
    # ----------------------------
    batch = []
    BATCH_SIZE = 500
    total = 0

    print("Starting streaming insert into MongoDB...")

    for row in df.toLocalIterator():
        batch.append({
            "platform": row["platform"],
            "review_clean": row["review_clean"],
            "rating": float(row["rating"]) if row["rating"] else 0.0
        })

        if len(batch) >= BATCH_SIZE:
            collection.insert_many(batch)
            total += len(batch)
            print(f"Inserted {total} records")
            batch = []

    # Insert remaining
    if batch:
        collection.insert_many(batch)
        total += len(batch)

    print(f"Finished inserting {total} records into MongoDB")

    client.close()
    spark.stop()


if __name__ == "__main__":
    main()