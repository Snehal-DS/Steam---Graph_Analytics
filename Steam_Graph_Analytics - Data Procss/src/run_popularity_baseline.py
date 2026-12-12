
from pathlib import Path
import csv
import math

from pyspark.sql import SparkSession, functions as F


BASE = Path(__file__).resolve().parents[1]

TRAIN_PATH = BASE / "data" / "processed" / "scgrec_l1_train_parquet"
TEST_PATH = (
    BASE / "data" / "external" / "scgrec" /
    "steam_data" / "test_data" / "test_game.txt"
)

OUTPUT_DIR = BASE / "data" / "processed" / "popularity_baseline_v1"

# Preserve the original data and previous outputs.
if OUTPUT_DIR.exists():
    raise FileExistsError(
        f"Output folder already exists: {OUTPUT_DIR}\n"
        "Inspect it before running again."
    )

OUTPUT_DIR.mkdir(parents=True)

spark = (
    SparkSession.builder
    .appName("SteamPopularityBaseline")
    .master("local[2]")
    .config("spark.driver.memory", "4g")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    # --------------------------------------------------
    # 1. Calculate game popularity using TRAIN data only
    # --------------------------------------------------

    print("Reading L1 training Parquet...")

    train = spark.read.parquet(str(TRAIN_PATH))

    popularity = (
        train.groupBy("app_id")
        .agg(F.count("*").alias("interaction_count"))
        .orderBy(
            F.desc("interaction_count"),
            F.asc("app_id")
        )
    )

    ranked_games = popularity.collect()

    print("Distinct training games:", len(ranked_games))

    ranking_file = OUTPUT_DIR / "popularity_ranked_games.csv"

    with open(ranking_file, "w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow([
            "rank",
            "app_id",
            "training_interaction_count"
        ])

        for rank, row in enumerate(ranked_games, start=1):
            writer.writerow([
                rank,
                row["app_id"],
                row["interaction_count"]
            ])

    # Top 20 games are recommended to every test user.
    recommendations = [
        int(row["app_id"])
        for row in ranked_games[:20]
    ]

    print("Top 10 popular AppIDs:", recommendations[:10])
    print("Top 20 popular AppIDs:", recommendations)

    # --------------------------------------------------
    # 2. Read test interactions
    # --------------------------------------------------

    print("\nReading test interactions...")

    raw_test = spark.read.text(str(TEST_PATH))

    parts = F.split(F.col("value"), ",")

    test_interactions = (
        raw_test
        .select(
            F.element_at(parts, 1).alias("user_id"),
            F.explode(
                F.slice(parts, 2, F.size(parts) - 1)
            ).alias("app_id")
        )
        .withColumn("app_id", F.col("app_id").cast("int"))
        .filter(
            F.col("user_id").isNotNull() &
            F.col("app_id").isNotNull()
        )
    )

    original_test_count = test_interactions.count()

    # Exclude the one known train/test overlapping pair.
    test_interactions = test_interactions.filter(
        ~(
            (F.col("user_id") == "76561197973222695") &
            (F.col("app_id") == 220)
        )
    )

    filtered_test_count = test_interactions.count()

    test_users = (
        test_interactions
        .groupBy("user_id")
        .agg(F.collect_set("app_id").alias("relevant_games"))
        .collect()
    )

    print("Original test interactions:", original_test_count)
    print("Excluded overlapping pairs:", original_test_count - filtered_test_count)
    print("Evaluation test interactions:", filtered_test_count)
    print("Test users:", len(test_users))

    # --------------------------------------------------
    # 3. Evaluate Precision, Recall and NDCG
    # --------------------------------------------------

    print("\nEvaluating popularity recommendations...")

    results = []

    for k in [10, 20]:
        precisions = []
        recalls = []
        ndcgs = []

        top_k = recommendations[:k]

        for user in test_users:
            relevant = set(user["relevant_games"])

            hits = [
                1 if game in relevant else 0
                for game in top_k
            ]

            hit_count = sum(hits)

            precision = hit_count / k
            recall = hit_count / len(relevant) if relevant else 0.0

            dcg = sum(
                hit / math.log2(position + 2)
                for position, hit in enumerate(hits)
            )

            ideal_hits = min(len(relevant), k)

            ideal_dcg = sum(
                1 / math.log2(position + 2)
                for position in range(ideal_hits)
            )

            ndcg = dcg / ideal_dcg if ideal_dcg > 0 else 0.0

            precisions.append(precision)
            recalls.append(recall)
            ndcgs.append(ndcg)

        results.append({
            "k": k,
            "precision": sum(precisions) / len(precisions),
            "recall": sum(recalls) / len(recalls),
            "ndcg": sum(ndcgs) / len(ndcgs),
            "test_users": len(test_users)
        })

    # --------------------------------------------------
    # 4. Save evaluation results
    # --------------------------------------------------

    metrics_file = OUTPUT_DIR / "popularity_evaluation_metrics.csv"

    with open(metrics_file, "w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=[
                "k",
                "precision",
                "recall",
                "ndcg",
                "test_users"
            ]
        )

        writer.writeheader()
        writer.writerows(results)

    print("\n========== POPULARITY BASELINE RESULTS ==========")

    for result in results:
        print(
            f"@{result['k']} | "
            f"Precision: {result['precision']:.6f} | "
            f"Recall: {result['recall']:.6f} | "
            f"NDCG: {result['ndcg']:.6f}"
        )

    print("\nRanked games:", ranking_file)
    print("Evaluation metrics:", metrics_file)
    print("POPULARITY BASELINE COMPLETED.")

finally:
    spark.stop()
