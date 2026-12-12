from pathlib import Path

from pyspark.sql import SparkSession, functions as F

BASE = Path("data/external/scgrec/steam_data")
GAME_FILE = BASE / "train_game.txt"
TIME_FILE = BASE / "train_time.txt"
OUTPUT = Path("data/processed/scgrec_l1_train_parquet")

EXPECTED_USERS = 3_908_744
EXPECTED_INTERACTIONS = 95_208_806

if OUTPUT.exists():
    raise FileExistsError(
        f"Output already exists: {OUTPUT}. "
        "Do not overwrite it without checking its contents."
    )

spark = (
    SparkSession.builder
    .appName("Prepare_SC GRec_L1_Interactions")
    .master("local[2]")
    .config("spark.driver.memory", "4g")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.sql.files.maxRecordsPerFile", "5000000")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    print("Reading training files...")

    game_lines = spark.read.text(str(GAME_FILE))
    time_lines = spark.read.text(str(TIME_FILE))

    game_parts = F.split("value", ",")
    time_parts = F.split("value", ",")

    games = game_lines.select(
        F.element_at(game_parts, 1).alias("user_id"),
        F.slice(game_parts, 2, F.size(game_parts) - 1).alias("app_ids")
    )

    times = time_lines.select(
        F.element_at(time_parts, 1).alias("user_id"),
        F.slice(time_parts, 2, F.size(time_parts) - 1).alias("playtimes")
    )

    print("Checking user counts...")

    game_users = games.count()
    time_users = times.count()

    print("Game-file users:", game_users)
    print("Time-file users:", time_users)

    if game_users != EXPECTED_USERS or time_users != EXPECTED_USERS:
        raise ValueError("Unexpected training user count.")

    print("Matching users...")

    paired = games.join(times, on="user_id", how="inner")

    paired_users = paired.count()
    print("Matched users:", paired_users)

    if paired_users != EXPECTED_USERS:
        raise ValueError("User matching failed. Check duplicate or missing IDs.")

    print("Checking game/playtime array lengths...")

    mismatches = paired.filter(
        F.size("app_ids") != F.size("playtimes")
    ).count()

    print("Array length mismatches:", mismatches)

    if mismatches != 0:
        raise ValueError("Game and playtime arrays do not match.")

    print("Expanding interactions into individual rows...")

    expanded = paired.select(
        "user_id",
        F.explode(
            F.arrays_zip("app_ids", "playtimes")
        ).alias("interaction")
    )

    raw = expanded.select(
        "user_id",
        F.col("interaction.app_ids").alias("raw_app_id"),
        F.col("interaction.playtimes").alias("raw_play_time")
    )

    print("Checking invalid IDs and playtime values...")

    invalid_ids = raw.filter(
        ~F.col("raw_app_id").rlike("^[0-9]+$")
    ).count()

    invalid_times = raw.filter(
        ~(
            (F.col("raw_play_time") == r"\N") |
            F.col("raw_play_time").rlike("^[0-9]+$")
        )
    ).count()

    print("Invalid AppIDs:", invalid_ids)
    print("Invalid playtime values:", invalid_times)

    if invalid_ids != 0 or invalid_times != 0:
        raise ValueError("Invalid values found. Parquet not written.")

    interactions = raw.select(
        F.col("user_id").cast("string").alias("user_id"),
        F.col("raw_app_id").cast("int").alias("app_id"),
        F.when(
            F.col("raw_play_time") == r"\N",
            F.lit(None).cast("long")
        ).otherwise(
            F.col("raw_play_time").cast("long")
        ).alias("play_time")
    )

    print("Saving L1 Parquet dataset...")

    interactions.write.mode("errorifexists").parquet(str(OUTPUT))

    print("Reading Parquet output for validation...")

    result = spark.read.parquet(str(OUTPUT))
    actual_count = result.count()

    print("\n========== L1 VALIDATION ==========")
    print("Expected interactions:", EXPECTED_INTERACTIONS)
    print("Actual interactions:", actual_count)
    print("Missing playtimes:", result.filter(F.col("play_time").isNull()).count())
    print("Zero playtimes:", result.filter(F.col("play_time") == 0).count())
    print("Distinct users:", result.select("user_id").distinct().count())
    print("Distinct games:", result.select("app_id").distinct().count())
    print("\nSchema:")
    result.printSchema()

    if actual_count != EXPECTED_INTERACTIONS:
        raise ValueError("Output interaction count does not match expected count.")

    print("\nSUCCESS: L1 training Parquet created and validated.")
    print("Output:", OUTPUT)

finally:
    spark.stop()
