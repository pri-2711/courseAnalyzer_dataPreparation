import subprocess
import sys
import time
import argparse
import logging
from datetime import datetime

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('analysis.log', encoding='utf-8'),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)


def run_command(command, description, critical=True):
    logger.info(f"\n {description}")
    logger.info(f"Command: {command}")

    try:
        start = time.time()
        result = subprocess.run(
            command,
            shell=True,
            check=True,
            capture_output=True,
            text=True
        )
        end = time.time()

        logger.info(f" Completed ({end - start:.1f}s)")
        if result.stdout:
            logger.info(result.stdout[-300:])
        return True

    except subprocess.CalledProcessError as e:
        logger.error(f" Failed: {description}")
        logger.error(e.stderr)
        if critical:
            sys.exit(1)
        return False


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--skip-reviews", action="store_true")
    parser.add_argument("--skip-labeled", action="store_true")
    parser.add_argument("--skip-sbert", action="store_true")
    args = parser.parse_args()

    logger.info(" STARTING FULL PIPELINE")
    logger.info(f"Time: {datetime.now()}")

    steps = []

    # ----------------------------
    # JOB A (Clean and store Course Data)
    # ----------------------------
    steps.append((
        "docker exec -it spark-master /spark/bin/spark-submit /tmp/job_a_clean_courses.py",
        "Job A: Clean Courses + Store Mongo"
    ))

    # ----------------------------
    # JOB B (Clean Review Data)
    # ----------------------------
    if not args.skip_reviews:
        steps.append((
            "docker exec -it spark-master /spark/bin/spark-submit /tmp/job_b_clean_reviews.py",
            "Job B: Clean Reviews"
        ))

    # ----------------------------
    # JOB C (prepare labeled data - for model)
    # ----------------------------
    if not args.skip_labeled:
        steps.append((
            "docker exec -it spark-master /spark/bin/spark-submit /tmp/job_c_clean_labeled.py",
            "Job C: Clean Labeled Data"
        ))

    # ----------------------------
    # JOB D (JOIN) → depends on A & B
    # ----------------------------
    if not args.skip_reviews:
        steps.append((
            "docker exec -it spark-master /spark/bin/spark-submit /tmp/job_d_join_courses_reviews.py",
            "Job D: Join Courses and Reviews"
        ))

    # ----------------------------
    # JOB E (PREP SBERT DATA)
    # ----------------------------
    if not args.skip_sbert:
        steps.append((
            "docker exec -it spark-master /spark/bin/spark-submit /tmp/job_e_prepare_data_sbert.py",
            "Job E: Prepare Data for SBERT"
        ))

    # ----------------------------
    # JOB F (STORE IN MONGO)
    # ----------------------------
    steps.append((
        "docker exec -it spark-master /spark/bin/spark-submit /tmp/job_f_store_data_mongo.py",
        "Job F: Store Data in MongoDB"
    ))

    # ----------------------------
    # JOB G (SBERT ANALYSIS)
    # ----------------------------
    if not args.skip_sbert:
        steps.append((
            "docker exec -it spark-master /spark/bin/spark-submit /tmp/job_g_sbert_analysis.py",
            "Job G: SBERT Analysis"
        ))

    # ----------------------------
    # RUN ALL STEPS
    # ----------------------------
    start_total = time.time()

    for cmd, desc in steps:
        run_command(cmd, desc)

    end_total = time.time()

    logger.info("\n" + "="*60)
    logger.info(" PIPELINE COMPLETE")
    logger.info("="*60)
    logger.info(f"Total time: {end_total - start_total:.1f}s")

    logger.info("\n Check Mongo:")
    logger.info("docker exec -it mongodb mongosh")
    logger.info("use course_analysis")
    logger.info("db.courses.find().limit(5)")

    logger.info(f"\nFinished at: {datetime.now()}")


if __name__ == "__main__":
    main()