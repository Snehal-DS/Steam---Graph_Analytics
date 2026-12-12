from pathlib import Path
from pyspark.sql import SparkSession, functions as F

PROJECT = Path(__file__).resolve().parent.parent

REVIEWS = PROJECT / "data/processed/steam_reviews_2020_2024_parquet"
CATALOGUE = PROJECT / "data/processed/steam_games_2020_2025.csv"

spark = (
    SparkSession.builder
    .appName("SteamAppIDMatching")
    .master("local[2]")
    .config("spark.driver.memory", "4g")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

try:
    reviews = spark.read.parquet(str(REVIEWS))
    catalogue = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(str(CATALOGUE))
    )

    review_apps = reviews.select("AppID").distinct()
    catalogue_apps = (
        catalogue.select(F.col("AppID").cast("int").alias("AppID"))
        .filter(F.col("AppID").isNotNull())
        .distinct()
    )

    matched = review_apps.join(catalogue_apps, "AppID", "inner")
    unmatched = review_apps.join(catalogue_apps, "AppID", "left_anti")

    print("\n========== APPID MATCHING ==========")
    print("Unique review AppIDs:", review_apps.count())
    print("Unique catalogue AppIDs:", catalogue_apps.count())
    print("Matched AppIDs:", matched.count())
    print("Unmatched review AppIDs:", unmatched.count())

    print("\n========== REVIEW ROW COVERAGE ==========")
    matched_rows = reviews.join(matched, "AppID", "inner").count()
    total_rows = reviews.count()

    print(f"Total review rows: {total_rows:,}")
    print(f"Rows belonging to matched games: {matched_rows:,}")
    print(f"Rows belonging to unmatched games: {total_rows - matched_rows:,}")

    print("\n========== UNMATCHED APPID SAMPLE ==========")
    unmatched.orderBy("AppID").show(20, truncate=False)

    print("\nSUCCESS: AppID matching analysis completed.")

finally:
    spark.stop()
