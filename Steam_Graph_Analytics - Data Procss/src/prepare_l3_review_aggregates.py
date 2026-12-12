
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE = Path(__file__).resolve().parents[1]

INPUT_PATH = BASE / "data" / "processed" / "steam_reviews_2020_2024_parquet"

OUTPUT_PATH = (
    BASE / "data" / "processed"
    / "steam_reviews_l3_monthly_metrics_parquet"
)

if not INPUT_PATH.exists():
    raise FileNotFoundError(f"Input Parquet not found: {INPUT_PATH}")

if OUTPUT_PATH.exists():
    raise FileExistsError(
        f"Output already exists: {OUTPUT_PATH}\n"
        "Please check it before running again."
    )

spark = (
    SparkSession.builder
    .appName("SteamReviewsL3MonthlyMetrics")
    .master("local[2]")
    .config("spark.driver.memory", "4g")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    # 1. Read review data.
    reviews = spark.read.parquet(str(INPUT_PATH))

    print("\n========== INPUT ==========")
    print("Review rows:", reviews.count())

    # 2. Standardize AppID column name.
    reviews = reviews.withColumnRenamed("AppID", "app_id")

    # 3. Check recommendation labels.
    print("\n========== RECOMMENDATION LABELS ==========")

    reviews.groupBy("recommend").count().orderBy(
        "recommend"
    ).show(truncate=False)

    # 4. Aggregate reviews by game and month.
    monthly = (
        reviews
        .withColumn(
            "period",
            F.date_format("review_date", "yyyy-MM")
        )
        .groupBy("app_id", "period")
        .agg(
            F.sum(
                F.when(F.col("recommend") == "Recommended", 1)
                .otherwise(0)
            ).cast("long").alias("positive_count"),

            F.sum(
                F.when(F.col("recommend") == "Not Recommended", 1)
                .otherwise(0)
            ).cast("long").alias("negative_count"),

            F.count("*").cast("long").alias("total_reviews")
        )
    )

    # 5. Calculate positive review share.
    # Formula: positive reviews / (positive + negative reviews).
    monthly = (
        monthly
        .withColumn(
            "positive_review_share",
            F.when(
                F.col("total_reviews") > 0,
                F.col("positive_count") / F.col("total_reviews")
            ).otherwise(None).cast("double")
        )
        # No controversy formula is specified in the study guide.
        .withColumn(
            "controversy",
            F.lit(None).cast("double")
        )
        .select(
            "app_id",
            "period",
            "positive_count",
            "negative_count",
            "total_reviews",
            "positive_review_share",
            "controversy"
        )
    )

    # 6. Validate aggregate data.
    print("\n========== AGGREGATE QUALITY ==========")

    aggregate_count = monthly.count()

    print("Aggregate rows:", aggregate_count)

    print(
        "Distinct games:",
        monthly.select("app_id").distinct().count()
    )

    print(
        "Null AppIDs:",
        monthly.filter(F.col("app_id").isNull()).count()
    )

    print(
        "Null periods:",
        monthly.filter(F.col("period").isNull()).count()
    )

    print(
        "Null positive review shares:",
        monthly.filter(
            F.col("positive_review_share").isNull()
        ).count()
    )

    invalid_counts = monthly.filter(
        (F.col("positive_count") < 0) |
        (F.col("negative_count") < 0) |
        (
            F.col("positive_count") + F.col("negative_count")
            != F.col("total_reviews")
        ) |
        (F.col("positive_review_share") < 0) |
        (F.col("positive_review_share") > 1)
    ).count()

    print("Invalid aggregate rows:", invalid_counts)

    # 7. Check date coverage.
    print("\n========== PERIOD COVERAGE ==========")

    monthly.select(
        F.min("period").alias("first_month"),
        F.max("period").alias("last_month")
    ).show()

    # 8. Show sample records.
    print("\n========== SAMPLE AGGREGATES ==========")

    monthly.orderBy("app_id", "period").show(
        20,
        truncate=False
    )

    if invalid_counts != 0:
        raise ValueError("Aggregate validation failed.")

    # 9. Save output.
    monthly.write.mode("error").parquet(str(OUTPUT_PATH))

    # 10. Read back and verify.
    saved = spark.read.parquet(str(OUTPUT_PATH))
    saved_count = saved.count()

    print("\n========== SAVED OUTPUT VALIDATION ==========")

    print("Saved rows:", saved_count)
    print("Output location:", OUTPUT_PATH)

    saved.printSchema()

    if saved_count != aggregate_count:
        raise ValueError(
            "Saved row count does not match aggregate row count."
        )

    print("\nL3 MONTHLY METRICS COMPLETED SUCCESSFULLY.")

finally:
    spark.stop()
