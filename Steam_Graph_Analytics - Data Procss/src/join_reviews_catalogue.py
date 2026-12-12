from pathlib import Path
from pyspark.sql import SparkSession, functions as F

PROJECT = Path(__file__).resolve().parent.parent

REVIEWS = PROJECT / "data/processed/steam_reviews_2020_2024_parquet"
CATALOGUE = PROJECT / "data/processed/steam_games_2020_2025.csv"
OUTPUT = PROJECT / "data/processed/steam_reviews_catalogue_matched_parquet"

EXPECTED_ROWS = 30_207_390

if OUTPUT.exists():
    raise FileExistsError(f"Output already exists: {OUTPUT}")

spark = (
    SparkSession.builder
    .appName("JoinSteamReviewsWithCatalogue")
    .master("local[2]")
    .config("spark.driver.memory", "4g")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

try:
    print("Reading Parquet reviews and game catalogue...")

    reviews = spark.read.parquet(str(REVIEWS))

    catalogue = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(CATALOGUE))
        .select(
            F.col("AppID").cast("int").alias("AppID"),
            "Name",
            "Release date",
            "Developers",
            "Publishers",
            "Genres",
            "Categories",
            "Tags"
        )
        .dropDuplicates(["AppID"])
    )

    print("Joining datasets using AppID...")

    joined = reviews.join(catalogue, on="AppID", how="inner")

    total = joined.count()

    print(f"\nExpected matched rows: {EXPECTED_ROWS:,}")
    print(f"Actual joined rows:    {total:,}")

    if total != EXPECTED_ROWS:
        raise ValueError(
            f"Join mismatch! Expected {EXPECTED_ROWS:,}, got {total:,}"
        )

    print("\nSaving combined Parquet dataset...")

    (
        joined.coalesce(12)
        .write
        .mode("errorifexists")
        .partitionBy("year")
        .parquet(str(OUTPUT))
    )

    print("\nReopening output for validation...")
    saved = spark.read.parquet(str(OUTPUT))
    saved_count = saved.count()

    if saved_count != EXPECTED_ROWS:
        raise ValueError(
            f"Saved row mismatch: expected {EXPECTED_ROWS:,}, got {saved_count:,}"
        )

    print(f"\nValidated saved rows: {saved_count:,}")

    print("\nCombined dataset schema:")
    saved.printSchema()

    print("\nReview counts by year:")
    saved.groupBy("year").count().orderBy("year").show()

    print("\nSUCCESS: Review and catalogue datasets joined successfully.")
    print(f"Output: {OUTPUT}")

finally:
    spark.stop()
