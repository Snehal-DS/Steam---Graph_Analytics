from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType
)

BASE = Path("data/external/scgrec/steam_data")
OUTPUT = Path("data/processed/scgrec_l2_game_metadata_parquet")

if OUTPUT.exists():
    raise FileExistsError(
        f"{OUTPUT} already exists. Check it before creating another output."
    )

spark = (
    SparkSession.builder
    .appName("Prepare_SC GRec_L2_Game_Metadata")
    .master("local[2]")
    .config("spark.driver.memory", "4g")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

info_schema = StructType([
    StructField("app_id", StringType(), True),
    StructField("name", StringType(), True),
    StructField("type", StringType(), True),
    StructField("price_raw", StringType(), True),
    StructField("release_date_raw", StringType(), True),
    StructField("metadata_attr_1", StringType(), True),
    StructField("metadata_attr_2", StringType(), True),
    StructField("metadata_attr_3", StringType(), True),
])

relation_schema = StructType([
    StructField("app_id", StringType(), True),
    StructField("value", StringType(), True),
])

def read_csv(path, schema):
    return (
        spark.read
        .schema(schema)
        .option("header", "false")
        .option("quote", '"')
        .option("escape", '"')
        .option("mode", "FAILFAST")
        .csv(str(path))
    )

try:
    print("Reading game metadata...")
    info = read_csv(BASE / "App_ID_Info.txt", info_schema)

    print("Reading genre relationships...")
    genres_raw = read_csv(BASE / "Games_Genres.txt", relation_schema)

    print("Reading publisher relationships...")
    publishers_raw = read_csv(
        BASE / "Games_Publishers.txt", relation_schema
    )

    info = info.select(
        F.col("app_id").cast("int").alias("app_id"),
        F.trim("name").alias("name"),
        F.trim("type").alias("type"),
        F.col("price_raw").cast("double").alias("price"),
        F.to_timestamp(
            "release_date_raw", "yyyy-MM-dd HH:mm:ss"
        ).alias("release_date"),
        "metadata_attr_1",
        "metadata_attr_2",
        "metadata_attr_3",
    )

    invalid_info = info.filter(
        F.col("app_id").isNull() | (F.col("app_id") <= 0)
    ).count()

    duplicate_info = (
        info.groupBy("app_id").count()
        .filter(F.col("count") > 1).count()
    )

    if invalid_info or duplicate_info:
        raise ValueError(
            f"Game metadata has {invalid_info} invalid IDs "
            f"and {duplicate_info} duplicate AppIDs. Stop for review."
        )

    print("Preparing genre relationships...")
    genres = (
        genres_raw
        .select(
            F.col("app_id").cast("int").alias("app_id"),
            F.trim("value").alias("genre")
        )
        .filter(
            F.col("app_id").isNotNull() &
            (F.col("app_id") > 0) &
            F.col("genre").isNotNull() &
            (F.col("genre") != "")
        )
        .dropDuplicates(["app_id", "genre"])
        .groupBy("app_id")
        .agg(F.sort_array(F.collect_set("genre")).alias("genres"))
    )

    print("Preparing publisher relationships...")
    publishers = (
        publishers_raw
        .select(
            F.col("app_id").cast("int").alias("app_id"),
            F.trim("value").alias("publisher")
        )
        .filter(
            F.col("app_id").isNotNull() &
            (F.col("app_id") > 0) &
            F.col("publisher").isNotNull() &
            (F.col("publisher") != "")
        )
        .dropDuplicates(["app_id", "publisher"])
        .groupBy("app_id")
        .agg(
            F.sort_array(F.collect_set("publisher")).alias("publishers")
        )
    )

    print("Combining game metadata...")
    result = (
        info
        .join(genres, "app_id", "left")
        .join(publishers, "app_id", "left")
        .withColumn(
            "genres",
            F.coalesce("genres", F.array().cast("array<string>"))
        )
        .withColumn(
            "publishers",
            F.coalesce("publishers", F.array().cast("array<string>"))
        )
    )

    print("Saving L2 Parquet...")
    result.write.mode("errorifexists").parquet(str(OUTPUT))

    print("Reading output for validation...")
    check = spark.read.parquet(str(OUTPUT))

    total = check.count()
    distinct_ids = check.select("app_id").distinct().count()

    print("\n========== L2 VALIDATION ==========")
    print("Total games:", total)
    print("Distinct AppIDs:", distinct_ids)
    print("Missing game names:", check.filter(
        F.col("name").isNull() | (F.trim("name") == "")
    ).count())
    print("Games without genres:", check.filter(
        F.size("genres") == 0
    ).count())
    print("Games without publishers:", check.filter(
        F.size("publishers") == 0
    ).count())
    print("Invalid release dates:", check.filter(
        F.col("release_date").isNull()
    ).count())

    print("\nSchema:")
    check.printSchema()

    if total != distinct_ids:
        raise ValueError("Duplicate AppIDs found in L2 output.")

    print("\nSUCCESS: L2 game metadata Parquet created.")
    print("Output:", OUTPUT)

finally:
    spark.stop()
