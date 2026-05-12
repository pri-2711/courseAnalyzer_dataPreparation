# Enhanced Course Sentiment Analysis with SBERT

This project provides comprehensive sentiment analysis of online courses using SBERT (Sentence BERT) with advanced scoring metrics including trend score, reliability score, and detailed sentiment analysis.

## 🚀 Quick Start

### 1. Start Services
```bash
docker-compose up -d
```

### 2. Install Dependencies
```bash
pip install -r requirements.txt
```

### 3. Run Complete Analysis
```bash
python run_complete_analysis.py
```

### 4. View Results
```bash
python view_results.py --top 10
```

## 🎯 Key Features

### Enhanced Sentiment Metrics
- **Trend Score (0-10)**: Multi-factor scoring based on:
  - Course rating (40% weight)
  - Student engagement (20% weight)
  - Sentiment momentum (20% weight)
  - Review volume (20% weight)

- **Reliability Score (0-10)**: Data quality assessment based on:
  - Review sample size (40% weight)
  - Sentiment confidence (30% weight)
  - Sentiment consistency (30% weight)

### Comprehensive Analysis
- **Sentiment Distribution**: Count of positive/negative/neutral reviews
- **Sentiment Value**: Numerical score from -1 (very negative) to +1 (very positive)
- **Positive Ratio**: Percentage of positive reviews
- **Confidence Scores**: Average confidence in sentiment classification
- **Enhanced Reference Embeddings**: 8 positive, 8 negative, 5 neutral reference texts

## 📁 Project Structure

```
courseAnalyzer_extended/
├── job_a_clean_courses.py          # Clean course data
├── job_b_clean_reviews.py          # Clean review data
├── job_c_clean_labeled.py          # Clean labeled data
├── job_d_join_courses_reviews.py   # Join courses with reviews
├── job_d_sbert_analysis.py         # 🔥 Enhanced SBERT analysis
├── load_analyzed_to_mongodb.py     # Load results to MongoDB
├── view_results.py                 # Display analysis results
├── run_complete_analysis.py        # 🚀 One-click execution script
├── requirements.txt                # Dependencies
├── docker-compose.yml              # Services configuration
└── README_ENHANCED.md              # This file
```

## 🔧 Technical Improvements

### Enhanced SBERT Implementation
- **Better Reference Embeddings**: Expanded reference texts for improved classification accuracy
- **Robust Error Handling**: Comprehensive try-catch blocks with detailed logging
- **Optimized Spark Processing**: Proper UDF implementation with JSON parsing
- **Memory Efficiency**: Model loaded once and reused across operations

### Advanced Scoring Algorithms
- **Trend Score Formula**: 
  ```
  trend_score = (rating/5 * 4) + log10(subscribers)/3 + (positive_ratio * 2) + log10(reviews)/2
  ```

- **Reliability Score Formula**:
  ```
  reliability_score = size_score + (avg_confidence * 3) + (consistency_ratio * 3)
  ```

## 📊 Output Metrics

Each course analysis includes:

```json
{
  "review_count_analyzed": 1250,
  "sentiment_distribution": {
    "positive": 890,
    "negative": 210,
    "neutral": 150
  },
  "avg_sentiment_confidence": 0.87,
  "sentiment_value": 0.544,
  "positive_ratio": 0.712,
  "trend_score": 8.45,
  "reliability_score": 7.89,
  "analyzed_at": "2024-04-28T23:40:15.123456"
}
```

## 🛠️ Usage Options

### Complete Pipeline
```bash
python run_complete_analysis.py
```

### Skip Data Preparation (if already done)
```bash
python run_complete_analysis.py --skip-data-prep
```

### Skip MongoDB Loading
```bash
python run_complete_analysis.py --skip-mongo-load
```

### Run Only SBERT Analysis
```bash
spark-submit --master spark://localhost:7077 job_d_sbert_analysis.py
```

### View Results
```bash
# Top 10 by trend score
python view_results.py --top 10

# Top 15 by reliability score
python view_results.py --top 15 --sort reliability_score

# Filter by platform
python view_results.py --platform coursera --top 20
```

## 🔍 Service Monitoring

The execution script automatically checks:
- **HDFS NameNode**: `hdfs dfsadmin -report`
- **MongoDB**: `mongosh --eval 'db.runCommand({ping: 1})'`
- **Spark Master**: `curl -s http://localhost:8080`

## 📈 Results Interpretation

### Trend Score
- **8-10**: Excellent trending course with high engagement and positive sentiment
- **6-8**: Good performance with room for improvement
- **4-6**: Average course with mixed indicators
- **0-4**: Poor performance, needs attention

### Reliability Score
- **8-10**: Highly reliable data with large sample size and consistent sentiment
- **6-8**: Good reliability with moderate sample size
- **4-6**: Moderate reliability, limited sample size
- **0-4**: Low reliability, very limited data

### Sentiment Value
- **0.5 to 1.0**: Strongly positive sentiment
- **0.0 to 0.5**: Moderately positive sentiment
- **-0.5 to 0.0**: Moderately negative sentiment
- **-1.0 to -0.5**: Strongly negative sentiment

## 🐛 Troubleshooting

### Common Issues

1. **Services Not Running**
   ```bash
   docker-compose up -d
   ```

2. **Memory Issues with SBERT**
   - Reduce Spark executor memory
   - Process data in smaller batches

3. **HDFS Connection Issues**
   - Check NameNode status: `http://localhost:9870`
   - Verify HDFS configuration in docker-compose.yml

4. **MongoDB Connection Issues**
   - Check MongoDB status: `docker logs mongodb`
   - Verify port 27017 is accessible

### Logs and Debugging

- **Pipeline Logs**: Check `analysis.log` for detailed execution logs
- **Spark Logs**: Check Spark UI at `http://localhost:8080`
- **MongoDB Logs**: Check `docker logs mongodb`

## 🔄 Pipeline Flow

1. **Data Preparation** (Optional)
   - Clean course data
   - Clean review data
   - Clean labeled data
   - Join courses with reviews

2. **SBERT Analysis** (Main Step)
   - Load courses with reviews from HDFS
   - Generate embeddings using SBERT
   - Calculate comprehensive sentiment metrics
   - Compute trend and reliability scores
   - Save results to HDFS

3. **MongoDB Loading** (Optional)
   - Download analyzed data from HDFS
   - Load into MongoDB collections
   - Create indexes for efficient querying

4. **Results Display**
   - Show top courses by various metrics
   - Platform-wise summaries
   - Detailed sentiment breakdowns

## 📝 Dependencies

Key packages and their versions:
- `pyspark==3.3.0` - Spark framework
- `sentence-transformers==2.2.2` - SBERT model
- `torch==2.0.1+cpu` - PyTorch (CPU version)
- `pymongo[srv]==4.3.3` - MongoDB driver
- `numpy==1.24.3` - Numerical computations

## 🎯 Performance Notes

- **Model Loading**: SBERT model loaded once per executor for efficiency
- **Batch Processing**: Reviews processed in batches for optimal memory usage
- **Adaptive Query Execution**: Spark adaptive optimization enabled
- **Partition Coalescing**: Automatic partition optimization for better performance

## 📊 Sample Output

```
📊 PIPELINE EXECUTION SUMMARY
================================================================================
Total execution time: 45.2 seconds
Steps completed: 5/5
🎉 All steps completed successfully!

📈 DISPLAYING RESULTS:
================================================================================
  Top 10 Courses by 🔥 TREND SCORE
================================================================================

  #   1  Machine Learning A-Z™: Hands-On Python & Data Science
         Platform     : udemy
         Trend Score  : 9.45 / 10
         Reliability  : 8.72 / 10
         Avg Rating   : 4.70 / 5
         Subscribers  : 1,234,567
         Reviews Analyzed: 45,678
         Positive Ratio  : 89.2%
         Sentiment Value : 0.756 (-1 to 1)
         Sentiments   : ✅ 40721 pos  😐 3846 neu  ❌ 1111 neg
```
