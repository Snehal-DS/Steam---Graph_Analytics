from pathlib import Path
from pyspark.sql import SparkSession, functions as F

PROJECT = Path(__file__).resolve().parent.parent
INPUT = PROJECT / "data/processed/steam_reviews_2020_2024_parquet"

if not INPUT.exists():
    raise FileNotFoundError(f"Parquet folder not found: {INPUT}")

spark = (
    SparkSession.builder
    .appName("ValidateSteamReviewsParquet")
    .master("local[2]")
    .config("spark.driver.memory", "4g")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

try:
    df = spark.read.parquet(str(INPUT))

    print("\n========== 1. PARQUET SCHEMA ==========")
    df.printSchema()

    print("\n========== 2. DATA VALIDATION ==========")
    stats = df.agg(
        F.count("*").alias("total_rows"),
        F.countDistinct("AppID").alias("unique_appids"),
        F.sum(F.col("AppID").isNull().cast("long")).alias("missing_appids"),
        F.sum(F.col("review_date").isNull().cast("long")).alias("missing_dates"),
        F.sum(F.col("recommend").isNull().cast("long")).alias("missing_recommend_labels"),
        F.sum(F.col("review").isNull().cast("long")).alias("missing_reviews"),
        F.min("AppID").alias("minimum_appid"),
        F.max("AppID").alias("maximum_appid")
    ).first()

    for key, value in stats.asDict().items():
        print(f"{key}: {value:,}" if isinstance(value, int) else f"{key}: {value}")

    print("\n========== 3. RECOMMENDATION LABELS ==========")
    (
        df.groupBy("recommend")
        .count()
        .orderBy(F.desc("count"))
        .show(truncate=False)
    )

    print("\n========== 4. YEAR COUNTS ==========")
    (
        df.groupBy("year")
        .count()
        .orderBy("year")
        .show()
    )

    print("\n========== 5. SAMPLE RECORDS ==========")
    df.select(
        "AppID", "user", "post_date", "recommend", "review"
    ).show(5, truncate=80)

    print("\nSUCCESS: Parquet validation report completed.")

finally:
    spark.stop()
