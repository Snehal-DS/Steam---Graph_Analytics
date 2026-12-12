from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder
    .appName("Validate_L1_Quality")
    .master("local[2]")
    .config("spark.driver.memory", "4g")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    df = spark.read.parquet(
        "data/processed/scgrec_l1_train_parquet"
    )

    total = df.count()
    distinct_pairs = df.select("user_id", "app_id").distinct().count()

    print("\n========== L1 QUALITY REPORT ==========")
    print("Total rows:", total)
    print("Distinct user-game pairs:", distinct_pairs)
    print("Duplicate user-game rows:", total - distinct_pairs)
    print("Null user IDs:", df.filter(F.col("user_id").isNull()).count())
    print("Invalid user IDs:", df.filter(~F.col("user_id").rlike("^[0-9]+$")).count())
    print("Null AppIDs:", df.filter(F.col("app_id").isNull()).count())
    print("Invalid AppIDs:", df.filter(F.col("app_id") <= 0).count())
    print("Negative playtimes:", df.filter(F.col("play_time") < 0).count())

finally:
    spark.stop()
