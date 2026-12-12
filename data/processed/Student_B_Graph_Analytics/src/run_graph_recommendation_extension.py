"""Optional graph-enhanced recommendation experiment.

Proposed method: community-constrained weighted-neighbour recommendation.
For a test user, sum shared-audience edge weights from the user's training
history to candidate games, retaining only edges whose endpoints have the
same Label Propagation community. Filter already-played games before ranking.

This is a project-proposed extension, not an equation or model from SCGRec.
It remains disabled in the example config until the team approves it and the
edge schema, reciprocal edges, test Parquet and LPA output have been verified.
"""

from __future__ import annotations

import argparse
import logging
import math
import time

from pyspark.sql import Window
from pyspark.sql import functions as F

from project_utils import configure_logging, ensure_output_is_new, load_config, resolve_project_path, save_json_report, start_spark


def metric_rows(recommendations, test_pairs, k: int):
    """Calculate fixed-K Precision, Recall and NDCG, including users with no recs."""
    users = test_pairs.groupBy("user_id").agg(F.countDistinct("app_id").alias("relevant_count"))
    hits = (
        recommendations.filter(F.col("rank") <= k)
        .join(
            test_pairs.withColumnRenamed("app_id", "candidate_app_id"),
            ["user_id", "candidate_app_id"],
            "inner",
        )
        .withColumn("discounted_gain", F.lit(1.0) / (F.log(F.col("rank") + F.lit(1.0)) / F.lit(math.log(2.0))))
        .groupBy("user_id")
        .agg(
            F.count(F.lit(1)).alias("hit_count"),
            F.sum("discounted_gain").alias("dcg"),
        )
    )
    per_user = (
        users.join(hits, "user_id", "left")
        .fillna({"hit_count": 0, "dcg": 0.0})
        .withColumn("precision_at_k", F.col("hit_count") / F.lit(float(k)))
        .withColumn("recall_at_k", F.col("hit_count") / F.col("relevant_count"))
        .withColumn(
            "ideal_dcg",
            F.expr(
                f"aggregate(sequence(1, least(relevant_count, {k})), "
                "cast(0.0 as double), (acc, i) -> acc + 1.0 / log2(i + 1))"
            ),
        )
        .withColumn("ndcg_at_k", F.when(F.col("ideal_dcg") > 0, F.col("dcg") / F.col("ideal_dcg")).otherwise(0.0))
    )
    summary = per_user.agg(
        F.avg("precision_at_k").alias("precision"),
        F.avg("recall_at_k").alias("recall"),
        F.avg("ndcg_at_k").alias("ndcg"),
        F.count("*").alias("evaluated_users"),
    ).first().asDict()
    return per_user, summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the optional community-constrained graph recommendation experiment.")
    parser.add_argument("--config", default="config/project_config.json")
    parser.add_argument("--output-name", default="graph_recommendation_v1")
    args = parser.parse_args()

    configure_logging()
    config = load_config(args.config)
    if not config.get("recommendation_extension", {}).get("enabled", False):
        raise SystemExit(
            "Recommendation extension is disabled. Discuss and approve the proposed method, "
            "then set recommendation_extension.enabled=true in project_config.json."
        )

    spark = start_spark(config, include_graphframes=False)
    try:
        paths = config["paths"]
        columns = config["columns"]
        graph_root = resolve_project_path(config, "graph_output_root")
        l1_path = resolve_project_path(config, "l1_parquet")
        test_path = resolve_project_path(config, "test_interactions_parquet")
        edge_path = graph_root / "behavioral_graph_v1" / "edges_parquet"
        lpa_path = graph_root / "behavioral_analytics_v1" / "label_propagation_parquet"
        for path in [l1_path, test_path, edge_path, lpa_path]:
            if not path.exists():
                raise FileNotFoundError(f"Required input not found: {path}")

        history_source = spark.read.parquet(str(l1_path))
        test_source = spark.read.parquet(str(test_path))
        h_user = columns["l1_user_id"]
        h_app = columns["l1_app_id"]
        t_user = columns.get("test_user_id", "user_id")
        t_app = columns.get("test_app_id", "app_id")
        for name, frame, required in [
            ("L1", history_source, [h_user, h_app]),
            ("test", test_source, [t_user, t_app]),
        ]:
            missing = [field for field in required if field not in frame.columns]
            if missing:
                raise ValueError(f"{name} input is missing columns: {missing}")

        history = history_source.select(
            F.col(h_user).cast("string").alias("user_id"),
            F.col(h_app).cast("long").alias("app_id"),
        ).dropDuplicates(["user_id", "app_id"])
        test_pairs = test_source.select(
            F.col(t_user).cast("string").alias("user_id"),
            F.col(t_app).cast("long").alias("app_id"),
        ).dropDuplicates(["user_id", "app_id"])

        # Limit the 95M-row training set to users who appear in the held-out set.
        test_users = test_pairs.select("user_id").distinct()
        test_user_history = history.join(test_users, "user_id", "inner")
        train_test_overlap = test_pairs.join(history, ["user_id", "app_id"], "inner").count()
        if config.get("recommendation_extension", {}).get("exclude_train_test_overlap", True):
            test_pairs = test_pairs.join(history, ["user_id", "app_id"], "left_anti")

        edges = spark.read.parquet(str(edge_path))
        required_edge_cols = ["src", "dst", "weight", "src_app_id", "dst_app_id"]
        missing_edge = [field for field in required_edge_cols if field not in edges.columns]
        if missing_edge:
            raise ValueError(f"Saved behavioural graph edges are missing columns: {missing_edge}")
        distinct_pairs = edges.select("src", "dst").distinct()
        reverse_pairs = distinct_pairs.select(F.col("dst").alias("src"), F.col("src").alias("dst"))
        missing_reverse = distinct_pairs.join(reverse_pairs, ["src", "dst"], "left_anti").count()
        if missing_reverse:
            raise ValueError(
                f"Graph recommender requires reciprocal edges; found {missing_reverse:,} directed pairs without reverse edges. "
                "Do not automatically repair this. Review the graph and configuration first."
            )

        communities = spark.read.parquet(str(lpa_path)).select(
            F.col("id"), F.col("label").cast("string").alias("community_id")
        )
        source_communities = communities.select(
            F.col("id").alias("src"), F.col("community_id").alias("src_community")
        )
        destination_communities = communities.select(
            F.col("id").alias("dst"), F.col("community_id").alias("dst_community")
        )
        same_community_edges = (
            edges.join(source_communities, "src", "inner")
            .join(destination_communities, "dst", "inner")
            .filter(F.col("src_community") == F.col("dst_community"))
            .select("src_app_id", "dst_app_id", "weight")
        )

        # Each historical game votes for its graph neighbours inside its own community.
        candidate_scores = (
            test_user_history.join(
                same_community_edges,
                test_user_history.app_id == same_community_edges.src_app_id,
                "inner",
            )
            .groupBy("user_id", F.col("dst_app_id").alias("candidate_app_id"))
            .agg(F.sum("weight").alias("score"))
        )
        seen = test_user_history.select(
            "user_id", F.col("app_id").alias("candidate_app_id")
        ).distinct()
        candidate_scores = candidate_scores.join(seen, ["user_id", "candidate_app_id"], "left_anti")

        rank_window = Window.partitionBy("user_id").orderBy(F.desc("score"), F.asc("candidate_app_id"))
        ranked = candidate_scores.withColumn("rank", F.row_number().over(rank_window))
        max_k = max(int(k) for k in config.get("recommendation_extension", {}).get("k_values", [10, 20]))
        top_recommendations = ranked.filter(F.col("rank") <= max_k)

        output_dir = resolve_project_path(config, "graph_output_root") / args.output_name
        ensure_output_is_new(output_dir)
        top_recommendations.write.mode("errorifexists").parquet(str(output_dir / "recommendations_parquet"))

        metric_report = {}
        for k in config.get("recommendation_extension", {}).get("k_values", [10, 20]):
            per_user, summary = metric_rows(top_recommendations, test_pairs, int(k))
            per_user.write.mode("errorifexists").parquet(str(output_dir / f"per_user_metrics_at_{k}_parquet"))
            metric_report[str(k)] = summary

        report = {
            "status": "COMPLETED",
            "method": "Community-constrained weighted-neighbour ranking (proposed extension; not SCGRec reproduction).",
            "formula": "score(u, j) = sum(weight(i, j)) over training-history games i of user u, restricted to edges where LPA_community(i) == LPA_community(j).",
            "input_paths": {"l1": str(l1_path), "test": str(test_path), "edges": str(edge_path), "lpa": str(lpa_path)},
            "test_users": test_users.count(),
            "train_test_overlapping_pairs_detected": train_test_overlap,
            "test_pairs_after_overlap_policy": test_pairs.count(),
            "candidate_users": candidate_scores.select("user_id").distinct().count(),
            "candidate_pairs": candidate_scores.count(),
            "recommendations_output": str(output_dir / "recommendations_parquet"),
            "metrics": metric_report,
            "limitations": [
                "Only users with available graph-neighbour candidates can receive graph recommendations.",
                "The graph is based on Student A's sampled shared-audience relation set.",
                "Evaluation must be compared with baselines using the same test pairs, overlap policy, K denominator and seen-item filtering.",
                "This project-proposed method requires team approval before being treated as the final model.",
            ],
        }
        save_json_report(report, output_dir / "graph_recommendation_report.json")
        logging.info("Graph recommendation extension finished. Results: %s", output_dir)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
