"""
view_results.py
================
Pretty-prints top courses by trend_score and reliability_score
from MongoDB.  Run after load_analyzed_to_mongodb.py.

    python view_results.py
    python view_results.py --top 20 --sort reliability_score
    python view_results.py --platform coursera
"""

import argparse
from pymongo import MongoClient, DESCENDING

MONGO_URI = "mongodb://localhost:27017/"
DB_NAME   = "course_analysis"


def separator(char="─", width=100):
    print(char * width)


def show_top(collection, sort_field: str, top_n: int, platform_filter: str = None):
    query = {}
    if platform_filter:
        query["platform"] = platform_filter

    docs = list(
        collection.find(query, {"_id": 0})
                  .sort(sort_field, DESCENDING)
                  .limit(top_n)
    )

    label_map = {
        "trend_score":       "🔥 TREND SCORE",
        "reliability_score": "🛡  RELIABILITY SCORE",
    }
    print(f"\n{'='*100}")
    print(f"  Top {top_n} Courses by {label_map.get(sort_field, sort_field.upper())}"
          + (f"  [platform: {platform_filter}]" if platform_filter else ""))
    print(f"{'='*100}\n")

    for rank, doc in enumerate(docs, 1):
        sentiment = doc.get("sentiment_distribution", {})
        print(f"  #{rank:>3}  {doc.get('course_title', 'N/A')[:70]}")
        print(f"         Platform     : {doc.get('platform', '?')}")
        print(f"         Trend Score  : {doc.get('trend_score', 0):.2f} / 10")
        print(f"         Reliability  : {doc.get('reliability_score', 0):.2f} / 10")
        print(f"         Avg Rating   : {doc.get('avg_rating', 0):.2f} / 5")
        print(f"         Subscribers  : {doc.get('num_subscribers', 0):,}")
        print(f"         Reviews Analyzed: {doc.get('review_count_analyzed', 0):,}")
        print(f"         Positive Ratio  : {doc.get('positive_ratio', 0)*100:.1f}%")
        print(f"         Sentiment Value : {doc.get('sentiment_value', 0):.3f} (-1 to 1)")
        print(f"         Sentiments   : ✅ {sentiment.get('positive',0)} pos  "
              f"😐 {sentiment.get('neutral',0)} neu  "
              f"❌ {sentiment.get('negative',0)} neg")
        separator()


def show_platform_summary(collection):
    pipeline = [
        {"$group": {
            "_id": "$platform",
            "course_count":    {"$sum": 1},
            "avg_trend":       {"$avg": "$trend_score"},
            "avg_reliability": {"$avg": "$reliability_score"},
            "avg_rating":      {"$avg": "$avg_rating"},
            "total_reviews":   {"$sum": "$review_count_analyzed"},
        }},
        {"$sort": {"avg_trend": -1}}
    ]
    results = list(collection.aggregate(pipeline))

    print(f"\n{'='*100}")
    print("  Platform Summary")
    print(f"{'='*100}\n")
    header = f"  {'Platform':<20} {'Courses':>8} {'Avg Trend':>12} {'Avg Reliability':>16} {'Avg Rating':>11} {'Total Reviews':>14}"
    print(header)
    separator()
    for r in results:
        print(f"  {r['_id']:<20} {r['course_count']:>8} "
              f"{r['avg_trend']:>12.2f} {r['avg_reliability']:>16.2f} "
              f"{r['avg_rating']:>11.2f} {r['total_reviews']:>14,}")
    separator()


def main():
    parser = argparse.ArgumentParser(description="View course analysis results from MongoDB")
    parser.add_argument("--top",      type=int,  default=10,             help="Number of top courses to show")
    parser.add_argument("--sort",     type=str,  default="trend_score",  help="Sort field: trend_score | reliability_score")
    parser.add_argument("--platform", type=str,  default=None,           help="Filter by platform (e.g. coursera, udemy, edx)")
    args = parser.parse_args()

    client     = MongoClient(MONGO_URI)
    db         = client[DB_NAME]
    collection = db["course_scores"]

    total = collection.count_documents({})
    if total == 0:
        print("No documents found in course_scores. Run load_analyzed_to_mongodb.py first.")
        return

    print(f"\nTotal courses in DB: {total:,}")

    show_platform_summary(collection)
    show_top(collection, args.sort, args.top, args.platform)

    # Also show opposite ranking if only one was requested
    other = "reliability_score" if args.sort == "trend_score" else "trend_score"
    show_top(collection, other, args.top, args.platform)

    client.close()


if __name__ == "__main__":
    main()
