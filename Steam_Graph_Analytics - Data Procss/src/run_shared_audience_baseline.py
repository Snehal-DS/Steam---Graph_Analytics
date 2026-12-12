
from pathlib import Path
import csv
import math

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window
from pyspark import StorageLevel


BASE = Path(__file__).resolve().parents[1]

TRAIN_PATH = BASE / "data" / "processed" / "scgrec_l1_train_parquet"
TEST_PATH = (
    BASE / "data" / "external" / "scgrec" /
    "steam_data" / "test_data" / "test_game.txt"
)

OUTPUT_DIR = BASE / "data" / "processed" / "shared_audience_baseline_v1"

SAMPLE_MODULUS = 39
TOP_NEIGHBORS = 50
TOP_K = 20

if OUTPUT_DIR.exists():
    raise FileExistsError(
        f"Output already exists: {OUTPUT_DIR}\n"
        "Inspect it before running again."
    )

OUTPUT_DIR.mkdir(parents=True)

spark = (
    SparkSession.builder
    .appName("SteamSharedAudienceBaseline")
    .master("local[2]")
    .config("spark.driver.memory", "4g")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    # --------------------------------------------------
    # 1. Read training data and create deterministic sample
    # --------------------------------------------------

    print("Reading L1 training data...")

    train = spark.read.parquet(str(TRAIN_PATH))

    sampled = (
        train
        .filter(
            F.pmod(
                F.xxhash64("user_id"),
                F.lit(SAMPLE_MODULUS)
            ) == 0
        )
        .select("user_id", "app_id")
        .dropDuplicates(["user_id", "app_id"])
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    sample_interactions = sampled.count()
    sample_users = sampled.select("user_id").distinct().count()

    print("Sampled users:", sample_users)
    print("Sampled interactions:", sample_interactions)

    # --------------------------------------------------
    # 2. Count users per game
    # --------------------------------------------------

    print("\nCalculating game audience sizes...")

    game_counts = (
        sampled.groupBy("app_id")
        .agg(F.count("*").alias("user_count"))
    )

    # --------------------------------------------------
    # 3. Generate pairs of games played by the same user
    # --------------------------------------------------

    print("Generating shared-audience game pairs...")

    a = sampled.alias("a")
    b = sampled.alias("b")

    pairs = (
        a.join(
            b,
            (F.col("a.user_id") == F.col("b.user_id")) &
            (F.col("a.app_id") < F.col("b.app_id")),
            "inner"
        )
        .select(
            F.col("a.app_id").alias("app_i"),
            F.col("b.app_id").alias("app_j")
        )
    )

    pair_counts = (
        pairs.groupBy("app_i", "app_j")
        .agg(F.count("*").alias("shared_users"))
    )

    # --------------------------------------------------
    # 4. Apply the original SCGRec Equation 1
    # --------------------------------------------------

    print("Calculating co-purchase scores...")

    counts_i = game_counts.select(
        F.col("app_id").alias("app_i"),
        F.col("user_count").alias("users_i")
    )

    counts_j = game_counts.select(
        F.col("app_id").alias("app_j"),
        F.col("user_count").alias("users_j")
    )

    scores = (
        pair_counts
        .join(F.broadcast(counts_i), "app_i")
        .join(F.broadcast(counts_j), "app_j")
        .withColumn(
            "co_purchase_score",
            F.col("shared_users") /
            (F.col("users_i") + F.col("users_j"))
        )
    )

    # Make the game relationship bidirectional.
    directed = (
        scores.select(
            F.col("app_i").alias("source_app_id"),
            F.col("app_j").alias("candidate_app_id"),
            "shared_users",
            "co_purchase_score"
        )
        .unionByName(
            scores.select(
                F.col("app_j").alias("source_app_id"),
                F.col("app_i").alias("candidate_app_id"),
                "shared_users",
                "co_purchase_score"
            )
        )
    )

    # Keep the top 50 related games for each source game.
    neighbor_window = Window.partitionBy(
        "source_app_id"
    ).orderBy(
        F.desc("co_purchase_score"),
        F.asc("candidate_app_id")
    )

    top_neighbors = (
        directed
        .withColumn(
            "neighbor_rank",
            F.row_number().over(neighbor_window)
        )
        .filter(F.col("neighbor_rank") <= TOP_NEIGHBORS)
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    neighbor_count = top_neighbors.count()

    print("Directed game relationships retained:", neighbor_count)

    neighbor_path = OUTPUT_DIR / "top_shared_audience_game_pairs_parquet"
    top_neighbors.write.parquet(str(neighbor_path))

    # --------------------------------------------------
    # 5. Read test interactions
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

    # Exclude the known overlapping train/test pair.
    test_interactions = test_interactions.filter(
        ~(
            (F.col("user_id") == "76561197973222695") &
            (F.col("app_id") == 220)
        )
    )

    test_count = test_interactions.count()

    test_user_ids = test_interactions.select("user_id").distinct()

    print("Original test interactions:", original_test_count)
    print("Excluded overlapping pairs:", original_test_count - test_count)

    # --------------------------------------------------
    # 6. Get training history for test users
    # --------------------------------------------------

    print("Getting test users' training histories...")

    user_history = (
        train
        .select("user_id", "app_id")
        .join(test_user_ids, "user_id", "inner")
        .dropDuplicates(["user_id", "app_id"])
    )

    # --------------------------------------------------
    # 7. Generate personalized candidate scores
    # --------------------------------------------------

    print("Generating personalized recommendations...")

    h = user_history.alias("h")
    n = top_neighbors.alias("n")

    candidate_scores = (
        h.join(
            n,
            F.col("h.app_id") == F.col("n.source_app_id"),
            "inner"
        )
        .select(
            F.col("h.user_id").alias("user_id"),
            F.col("n.candidate_app_id").alias("candidate_app_id"),
            F.col("n.co_purchase_score").alias("score")
        )
        .groupBy("user_id", "candidate_app_id")
        .agg(F.sum("score").alias("recommendation_score"))
    )

    # Never recommend a game already played by that user.
    seen_games = user_history.select(
        "user_id",
        F.col("app_id").alias("candidate_app_id")
    ).dropDuplicates()

    candidate_scores = candidate_scores.join(
        seen_games,
        ["user_id", "candidate_app_id"],
        "left_anti"
    )

    recommendation_window = Window.partitionBy(
        "user_id"
    ).orderBy(
        F.desc("recommendation_score"),
        F.asc("candidate_app_id")
    )

    recommendations = (
        candidate_scores
        .withColumn(
            "rank",
            F.row_number().over(recommendation_window)
        )
        .filter(F.col("rank") <= TOP_K)
        .select(
            "user_id",
            "rank",
            F.col("candidate_app_id").alias("app_id"),
            "recommendation_score"
        )
    )

    recommendation_path = OUTPUT_DIR / "user_recommendations_parquet"
    recommendations.write.parquet(str(recommendation_path))

    # --------------------------------------------------
    # 8. Evaluate against held-out test interactions
    # --------------------------------------------------

    print("Evaluating recommendations...")

    relevant_by_user = (
        test_interactions
        .groupBy("user_id")
        .agg(F.collect_set("app_id").alias("relevant_games"))
    )

    recommendations_by_user = (
        recommendations
        .groupBy("user_id")
        .agg(
            F.sort_array(
                F.collect_list(
                    F.struct("rank", "app_id")
                )
            ).alias("ranked_games")
        )
    )

    evaluation_users = (
        relevant_by_user
        .join(recommendations_by_user, "user_id", "left")
        .collect()
    )

    results = []

    for k in [10, 20]:
        precisions = []
        recalls = []
        ndcgs = []

        for user in evaluation_users:
            relevant = set(user["relevant_games"])

            ranked = user["ranked_games"] or []
            recommended = [
                item["app_id"] for item in ranked[:k]
            ]

            hits = [
                1 if game in relevant else 0
                for game in recommended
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

            ndcg = dcg / ideal_dcg if ideal_dcg else 0.0

            precisions.append(precision)
            recalls.append(recall)
            ndcgs.append(ndcg)

        results.append({
            "k": k,
            "precision": sum(precisions) / len(precisions),
            "recall": sum(recalls) / len(recalls),
            "ndcg": sum(ndcgs) / len(ndcgs),
            "test_users": len(evaluation_users)
        })

    # --------------------------------------------------
    # 9. Save evaluation metrics and methodology
    # --------------------------------------------------

    metrics_file = OUTPUT_DIR / "shared_audience_evaluation_metrics.csv"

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

    methodology_file = OUTPUT_DIR / "methodology.txt"

    with open(methodology_file, "w", encoding="utf-8") as file:
        file.write(
            "Shared-audience recommendation baseline\n"
            "Formula: shared users / (users of game i + users of game j)\n"
            "Source: SCGRec paper, Equation 1.\n"
            f"Training-user sample: deterministic hash sample, modulus {SAMPLE_MODULUS}\n"
            f"Sampled users: {sample_users}\n"
            f"Sampled interactions: {sample_interactions}\n"
            f"Top neighbors retained per source game: {TOP_NEIGHBORS}\n"
            "User recommendation score: sum of co-purchase scores "
            "from games in the user's training history.\n"
            "Previously played games are excluded from recommendations.\n"
            "Known overlapping train/test pair excluded from evaluation.\n"
            "The co-purchase audience counts are sample-based, not full-data counts.\n"
        )

    print("\n========== SHARED-AUDIENCE RESULTS ==========")

    for result in results:
        print(
            f"@{result['k']} | "
            f"Precision: {result['precision']:.6f} | "
            f"Recall: {result['recall']:.6f} | "
            f"NDCG: {result['ndcg']:.6f}"
        )

    print("\nSampled users:", sample_users)
    print("Sampled interactions:", sample_interactions)
    print("Directed game relationships:", neighbor_count)
    print("Evaluation users:", len(evaluation_users))
    print("Metrics:", metrics_file)
    print("Recommendations:", recommendation_path)
    print("SHARED-AUDIENCE BASELINE COMPLETED.")

finally:
    spark.stop()
