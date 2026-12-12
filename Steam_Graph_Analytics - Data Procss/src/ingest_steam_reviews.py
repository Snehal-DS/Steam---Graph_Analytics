from pathlib import Path
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, IntegerType

# ---------- PATHS ----------
PROJECT = Path(__file__).resolve().parent.parent
INPUT = PROJECT / "data/external/steam_reviews_2020_2024/reviews_raw/Game Reviews"
OUTPUT = PROJECT / "data/processed/steam_reviews_2020_2024_parquet"

EXPECTED_ROWS = 31_119_047

# ---------- CHECKS ----------
if not INPUT.exists():
    raise FileNotFoundError(f"Input folder not found: {INPUT}")

if OUTPUT.exists():
    raise FileExistsError(
        f"Output already exists: {OUTPUT}\n"
        "Rename or inspect it before running. This script will not overwrite it."
    )

files = list(INPUT.glob("*.csv"))
print(f"CSV files found: {len(files):,}")

if len(files) != 23_107:
    raise ValueError(f"Expected 23,107 CSV files, found {len(files):,}")

# ---------- SPARK ----------
spark = (
    SparkSession.builder
    .appName("SteamReviews2020to2024Ingestion")
    .master("local[2]")
    .config("spark.driver.memory", "4g")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "true")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

try:
    print("\nReading review CSV files...")

    df = (
        spark.read
        .option("header", True)
        .option("multiLine", True)
        .option("escape", '"')
        .option("encoding", "UTF-8")
        .option("mode", "PERMISSIVE")
        .csv(str(INPUT / "*.csv"))
    )

    required = [
        "user", "playtime", "post_date", "helpfulness",
        "review", "recommend", "early_access_review"
    ]

    missing = set(required) - set(df.columns)
    if missing:
        raise ValueError(f"Missing columns: {missing}")

    # Extract AppID from the source filename.
    df = df.withColumn(
        "source_file", F.input_file_name()
    ).withColumn(
        "AppID",
        F.regexp_extract(F.col("source_file"), r"([0-9]+)_([0-9]+)\.csv$", 1)
        .cast(IntegerType())
    )

    # Parse dates such as May 16, 2021.
    df = df.withColumn(
        "review_date",
        F.to_date(F.trim(F.col("post_date")), "MMMM d, yyyy")
    )

    df = df.withColumn(
        "year", F.year("review_date")
    )

    print("\nFiltering reviews from 2020 through 2024...")
    filtered = df.filter(
        F.col("year").between(2020, 2024)
    )

    # Fail rather than silently save rows with missing identifiers/dates.
    invalid = filtered.filter(
        F.col("AppID").isNull() | F.col("review_date").isNull()
    ).count()

    if invalid:
        raise ValueError(f"{invalid:,} filtered rows have invalid AppID/date")

    actual = filtered.count()
    print(f"\nFiltered review rows: {actual:,}")
    print(f"Expected review rows: {EXPECTED_ROWS:,}")

    if actual != EXPECTED_ROWS:
        raise ValueError(
            f"Row-count mismatch! Expected {EXPECTED_ROWS:,}, got {actual:,}"
        )

    # Keep original columns plus AppID, review_date and year.
    result = filtered.select(
        "AppID", "user", "playtime", "post_date",
        "review_date", "helpfulness", "review",
        "recommend", "early_access_review", "year"
    )

    print("\nWriting year-partitioned Parquet...")
    (
        result.write
        .mode("errorifexists")
        .partitionBy("year")
        .parquet(str(OUTPUT))
    )

    print("\nReopening Parquet for validation...")
    saved = spark.read.parquet(str(OUTPUT))
    saved_count = saved.count()

    print(f"Saved rows: {saved_count:,}")
    print("Rows by year:")
    saved.groupBy("year").count().orderBy("year").show()

    if saved_count != EXPECTED_ROWS:
        raise ValueError("Saved Parquet row count does not match expected count")

    print("\nSUCCESS: Review ingestion and Parquet validation completed.")
    print(f"Output: {OUTPUT}")

finally:
    spark.stop()
