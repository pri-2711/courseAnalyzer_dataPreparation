from pymongo import MongoClient
from sentence_transformers import SentenceTransformer
import numpy as np
import math
from datetime import datetime
from collections import defaultdict

# ----------------------------
# CONNECT MONGO
# ----------------------------
client = MongoClient("mongodb://localhost:27017/")
db = client["course_analysis"]
collection = db["reviews_clean"]
output = db["courses_analyzed"]

output.drop()
print("Cleared previous analyzed collection")

# ----------------------------
# LOAD SBERT MODEL
# ----------------------------
model = SentenceTransformer("all-MiniLM-L6-v2")

POS = model.encode(["excellent course", "great learning", "amazing content"], normalize_embeddings=True)
NEG = model.encode(["bad course", "poor explanation", "waste of time"], normalize_embeddings=True)
NEU = model.encode(["average course", "okay content"], normalize_embeddings=True)

# ----------------------------
# FETCH DATA FROM MONGO
# ----------------------------
print("Fetching data from Mongo...")
cursor = collection.find({}, {"platform":1, "review_clean":1, "rating":1, "course_title":1})

course_reviews = defaultdict(list)

for doc in cursor:
    course = doc.get("course_title", "unknown")
    text = doc.get("review_clean")

    if text:
        course_reviews[course].append(text)

print(f"Total courses: {len(course_reviews)}")

# ----------------------------
# PROCESS EACH COURSE
# ----------------------------
results = []

for course, reviews in course_reviews.items():

    if not reviews:
        continue

    # Batch embeddings
    embeddings = model.encode(reviews, batch_size=32, normalize_embeddings=True)

    sentiments = []
    for emb in embeddings:
        pos = np.max(np.dot(POS, emb))
        neg = np.max(np.dot(NEG, emb))
        neu = np.max(np.dot(NEU, emb))

        scores = {"positive": pos, "negative": neg, "neutral": neu}
        sentiments.append(max(scores, key=scores.get))

    total = len(sentiments)
    pos_count = sentiments.count("positive")
    neg_count = sentiments.count("negative")

    sentiment_value = (pos_count - neg_count) / total if total else 0

    # Trend score (simplified)
    trend_score = min(max((pos_count / total) * 10, 0), 10)

    # Reliability score
    reliability_score = min(max(math.log10(total + 1) * 3, 0), 10)

    results.append({
        "course_title": course,
        "review_count": total,
        "positive_ratio": pos_count / total,
        "sentiment_value": sentiment_value,
        "trend_score": round(trend_score, 2),
        "reliability_score": round(reliability_score, 2),
        "analyzed_at": datetime.now().isoformat()
    })

# ----------------------------
# STORE RESULTS
# ----------------------------
print("Inserting results into Mongo...")

BATCH = 200
for i in range(0, len(results), BATCH):
    output.insert_many(results[i:i+BATCH])

print(f"Inserted {len(results)} analyzed courses")

client.close()