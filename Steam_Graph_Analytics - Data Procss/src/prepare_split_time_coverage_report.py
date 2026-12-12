
from pathlib import Path
import csv

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE = Path(__file__).resolve().parents[1]
RAW = BASE / "data" / "external" / "scgrec" / "steam_data"
PROCESSED = BASE / "data" / "processed"

L1_PATH = PROCESSED / "scgrec_l1_train_parquet"
L2_PATH = PROCESSED / "scgrec_l2_game_metadata_parquet"
L3_PATH = PROCESSED / "steam_reviews_l3_monthly_metrics_parquet"

OUTPUT = PROCESSED / "split_time_coverage_reports_v2"

SPLITS = {
    "train": (
        RAW / "train_game.txt",
        RAW / "train_time.txt"
    ),
    "validation": (
        RAW / "valid_data" / "valid_game.txt",
        RAW / "valid_data" / "valid_time.txt"
    ),
    "test": (
        RAW / "test_data" / "test_game.txt",
        RAW / "test_data" / "test_time.txt"
    )
}

for path in [L1_PATH, L2_PATH, L3_PATH]:
    if not path.exists():
        raise FileNotFoundError(f"Missing prepared dataset: {path}")

for split, paths in SPLITS.items():
    for path in paths:
        if not path.exists():
            raise FileNotFoundError(f"Missing {split} file: {path}")

if OUTPUT.exists():
    raise FileExistsError(
        f"Report folder already exists: {OUTPUT}\n"
        "Inspect it before running again."
    )

OUTPUT.mkdir(parents=True)

spark = (
    SparkSession.builder
    .appName("SteamSplitAndTimeCoverage")
    .master("local[2]")
    .config("spark.driver.memory", "4g")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


def write_csv(filename, header, rows):
    with open(
        OUTPUT / filename,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:
        writer = csv.writer(file)
        writer.writerow(header)
        writer.writerows(rows)


def read_raw_split(game_path, time_path, split_name):
    print(f"\nReading {split_name} source files...")

    games = (
        spark.read.text(str(game_path))
        .select(F.col("value").alias("game_line"))
        .withColumn(
            "game_fields",
            F.split("game_line", ",")
        )
        .withColumn(
            "user_id",
            F.element_at("game_fields", 1)
        )
    )

    times = (
        spark.read.text(str(time_path))
        .select(F.col("value").alias("time_line"))
        .withColumn(
            "time_fields",
            F.split("time_line", ",")
        )
        .withColumn(
            "user_id",
            F.element_at("time_fields", 1)
        )
    )

    game_users = games.count()
    time_users = times.count()

    paired = games.join(times, "user_id", "inner")

    mismatches = paired.filter(
        (F.size("game_fields") != F.size("time_fields"))
    ).count()

    # Convert positional game and playtime values into interaction rows.
    interactions = (
        paired
        .select(
            "user_id",
            "game_fields",
            "time_fields",
            F.posexplode(
                F.slice(
                    F.col("game_fields"),
                    2,
                    F.size("game_fields") - 1
                )
            ).alias("position", "app_id_text")
        )
        .withColumn(
            "play_time_text",
            F.element_at(
                F.col("time_fields"),
                F.col("position") + 2
            )
        )
        .withColumn(
            "app_id",
            F.col("app_id_text").cast("integer")
        )
        .withColumn(
            "play_time",
            F.when(
                F.col("play_time_text") == r"\N",
                F.lit(None).cast("long")
            ).otherwise(
                F.col("play_time_text").cast("long")
            )
        )
        .select("user_id", "app_id", "play_time")
    )

    total_interactions = interactions.count()
    invalid_app_ids = interactions.filter(
        F.col("app_id").isNull()
    ).count()

    missing_playtimes = interactions.filter(
        F.col("play_time").isNull()
    ).count()

    zero_playtimes = interactions.filter(
        F.col("play_time") == 0
    ).count()

    negative_playtimes = interactions.filter(
        F.col("play_time") < 0
    ).count()

    distinct_users = interactions.select("user_id").distinct().count()
    distinct_games = interactions.select("app_id").distinct().count()

    duplicate_pairs = (
        total_interactions
        - interactions.select("user_id", "app_id").distinct().count()
    )

    print(f"{split_name} game-file rows: {game_users:,}")
    print(f"{split_name} time-file rows: {time_users:,}")
    print(f"{split_name} interaction rows: {total_interactions:,}")
    print(f"{split_name} distinct users: {distinct_users:,}")
    print(f"{split_name} distinct games: {distinct_games:,}")
    print(f"{split_name} array-length mismatches: {mismatches:,}")
    print(f"{split_name} invalid AppIDs: {invalid_app_ids:,}")
    print(f"{split_name} missing playtimes: {missing_playtimes:,}")
    print(f"{split_name} zero playtimes: {zero_playtimes:,}")
    print(f"{split_name} negative playtimes: {negative_playtimes:,}")
    print(f"{split_name} duplicate user-game pairs: {duplicate_pairs:,}")

    metrics = {
        "split": split_name,
        "game_file_user_rows": game_users,
        "time_file_user_rows": time_users,
        "matched_user_rows": paired.count(),
        "distinct_users": distinct_users,
        "interaction_rows": total_interactions,
        "distinct_games": distinct_games,
        "array_length_mismatches": mismatches,
        "invalid_app_ids": invalid_app_ids,
        "missing_playtimes": missing_playtimes,
        "zero_playtimes": zero_playtimes,
        "negative_playtimes": negative_playtimes,
        "duplicate_user_game_pairs": duplicate_pairs
    }

    return metrics, interactions


try:
    # 1. Read the three raw splits.
    split_metrics = []
    raw_interactions = {}

    for split_name, (game_path, time_path) in SPLITS.items():
        metrics, interactions = read_raw_split(
            game_path,
            time_path,
            split_name
        )
        split_metrics.append(metrics)
        raw_interactions[split_name] = interactions

    # 2. Compare training source with prepared L1 Parquet.
    print("\n========== L1 PARQUET CROSS-CHECK ==========")

    l1 = spark.read.parquet(str(L1_PATH))

    l1_rows = l1.count()
    l1_users = l1.select("user_id").distinct().count()
    l1_games = l1.select("app_id").distinct().count()

    train_source_rows = next(
        x["interaction_rows"]
        for x in split_metrics
        if x["split"] == "train"
    )

    print(f"L1 Parquet interactions: {l1_rows:,}")
    print(f"Raw train interactions: {train_source_rows:,}")
    print(f"L1 distinct users: {l1_users:,}")
    print(f"L1 distinct games: {l1_games:,}")

    # 3. User overlap between splits.
    print("\n========== USER OVERLAP ==========")

    user_sets = {
        name: df.select("user_id").distinct()
        for name, df in raw_interactions.items()
    }

    user_pairs = [
        ("train", "validation"),
        ("train", "test"),
        ("validation", "test")
    ]

    user_overlap_rows = []

    for a, b in user_pairs:
        overlap = (
            user_sets[a]
            .join(user_sets[b], "user_id", "inner")
            .count()
        )

        user_overlap_rows.append([a, b, overlap])
        print(f"{a} / {b} shared users: {overlap:,}")

    # 4. Interaction-pair overlap.
    print("\n========== USER-GAME PAIR OVERLAP ==========")

    train_pairs = (
        l1.select("user_id", "app_id")
        .distinct()
    )

    validation_pairs = (
        raw_interactions["validation"]
        .select("user_id", "app_id")
        .distinct()
    )

    test_pairs = (
        raw_interactions["test"]
        .select("user_id", "app_id")
        .distinct()
    )

    interaction_overlap_rows = []

    for split_name, split_pairs in [
        ("validation", validation_pairs),
        ("test", test_pairs)
    ]:
        overlap = (
    train_pairs
    .join(
        F.broadcast(split_pairs),
        ["user_id", "app_id"],
        "inner"
    )
    .count()
)

        interaction_overlap_rows.append(
            ["train", split_name, overlap]
        )

        print(f"Train / {split_name} shared pairs: {overlap:,}")

    valid_test_overlap = (
        validation_pairs
        .join(
            test_pairs,
            ["user_id", "app_id"],
            "inner"
        )
        .count()
    )

    interaction_overlap_rows.append(
        ["validation", "test", valid_test_overlap]
    )

    print(
        "Validation / test shared pairs:",
        f"{valid_test_overlap:,}"
    )

    # 5. Calendar date coverage from L2 and L3.
    print("\n========== CALENDAR DATE COVERAGE ==========")

    l2 = spark.read.parquet(str(L2_PATH))
    l3 = spark.read.parquet(str(L3_PATH))

    l2.select(
        F.min("release_date").alias("earliest_release_date"),
        F.max("release_date").alias("latest_release_date")
    ).show(truncate=False)

    l3.select(
        F.min("period").alias("first_review_month"),
        F.max("period").alias("last_review_month")
    ).show(truncate=False)

    l2_dates = l2.agg(
    F.date_format(
        F.min("release_date"), "yyyy-MM-dd"
    ).alias("min_date"),
    F.date_format(
        F.max("release_date"), "yyyy-MM-dd"
    ).alias("max_date")
).first()

    l3_periods = l3.agg(
        F.min("period").alias("min_period"),
        F.max("period").alias("max_period")
    ).first()

    # 6. Write reports.
    split_header = list(split_metrics[0].keys())

    write_csv(
        "split_quality_summary.csv",
        split_header,
        [
            [row[column] for column in split_header]
            for row in split_metrics
        ]
    )

    write_csv(
        "user_overlap_summary.csv",
        ["split_a", "split_b", "shared_users"],
        user_overlap_rows
    )

    write_csv(
        "interaction_overlap_summary.csv",
        ["split_a", "split_b", "shared_user_game_pairs"],
        interaction_overlap_rows
    )

    write_csv(
        "calendar_coverage_summary.csv",
        ["dataset", "coverage_start", "coverage_end", "meaning"],
        [
            [
                "L1 SCGRec interactions",
                "Not available",
                "Not available",
                "Playtime values are not calendar timestamps"
            ],
            [
                "L2 SCGRec metadata",
                str(l2_dates["min_date"]),
                str(l2_dates["max_date"]),
                "Game release dates"
            ],
            [
                "L3 Steam reviews",
                l3_periods["min_period"],
                l3_periods["max_period"],
                "Monthly review periods"
            ]
        ]
    )

    # 7. Final consistency checks.
    print("\n========== FINAL CHECKS ==========")

    print(
        "Raw train interactions equal L1 Parquet:",
        train_source_rows == l1_rows
    )

    print("Reports saved to:", OUTPUT)

    print("\nGenerated files:")
    print("- split_quality_summary.csv")
    print("- user_overlap_summary.csv")
    print("- interaction_overlap_summary.csv")
    print("- calendar_coverage_summary.csv")

    print("\nSPLIT AND TIME COVERAGE REPORT COMPLETED.")

finally:
    spark.stop()
