"""Evaluate a metadata-context extension on the fixed directed baseline graph.

This is deliberately an evaluation runner, not a graph builder. It verifies
the saved directed edges against the baseline, validates the keyed raw splits,
and checks baseline top-20 identity before any validation alpha selection.
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import math
import os
import platform
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F


BASE = Path(__file__).resolve().parents[1]
LOG = logging.getLogger("stage_a")


def resolve(base: Path, value: str) -> Path:
    path = Path(value)
    return path if path.is_absolute() else base / path


def write_json(value: dict[str, Any], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False, default=str), encoding="utf-8")


def configure_logging(path: Path) -> None:
    LOG.setLevel(logging.INFO)
    LOG.handlers.clear()
    formatter = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
    for handler in (logging.StreamHandler(sys.stdout), logging.FileHandler(path, encoding="utf-8")):
        handler.setFormatter(formatter)
        LOG.addHandler(handler)


def assert_columns(frame: DataFrame, required: list[str], name: str) -> None:
    missing = [column for column in required if column not in frame.columns]
    if missing:
        raise ValueError(f"{name} is missing required columns: {missing}")


def read_split(spark: SparkSession, game_path: Path, time_path: Path, name: str) -> tuple[DataFrame, DataFrame, dict[str, Any]]:
    """Parse explicit user keys, join game/time lines by key, then align arrays by position."""
    def keyed_lines(path: Path, alias: str) -> DataFrame:
        fields = F.split(F.col("value"), ",")
        return (
            spark.read.text(str(path))
            .select(fields.alias("fields"))
            .withColumn("user_id", F.element_at("fields", 1))
            .select("user_id", F.col("fields").alias(alias))
        )

    games = keyed_lines(game_path, "game_fields")
    times = keyed_lines(time_path, "time_fields")
    game_lines, time_lines = games.count(), times.count()
    game_duplicates = games.groupBy("user_id").count().filter(F.col("count") != 1).count()
    time_duplicates = times.groupBy("user_id").count().filter(F.col("count") != 1).count()
    game_only = games.select("user_id").join(times.select("user_id"), "user_id", "left_anti").count()
    time_only = times.select("user_id").join(games.select("user_id"), "user_id", "left_anti").count()
    if game_duplicates or time_duplicates or game_only or time_only:
        raise ValueError(f"{name} split user-key integrity failed: game_duplicates={game_duplicates}, time_duplicates={time_duplicates}, game_only={game_only}, time_only={time_only}")

    paired = games.join(times, "user_id", "inner")
    mismatches = paired.filter(F.size("game_fields") != F.size("time_fields")).count()
    if mismatches:
        raise ValueError(f"{name} split has {mismatches} game/time array-length mismatches")

    interactions = (
        paired.select("user_id", "game_fields", "time_fields",
                      F.posexplode(F.slice("game_fields", 2, F.size("game_fields") - 1)).alias("position", "app_text"))
        .withColumn("app_id", F.col("app_text").cast("long"))
        .drop("app_text")
        .select("user_id", "position", "app_id", F.element_at("time_fields", F.col("position") + F.lit(2)).alias("play_time_text"))
    )
    invalid_app_ids = interactions.filter(F.col("app_id").isNull()).count()
    duplicate_pairs = interactions.groupBy("user_id", "app_id").count().filter(F.col("count") != 1).count()
    if invalid_app_ids or duplicate_pairs:
        raise ValueError(f"{name} split data quality failed: invalid_app_ids={invalid_app_ids}, duplicate_pairs={duplicate_pairs}")
    pair_frame = interactions.select("user_id", "app_id").cache()
    report = {
        "split": name,
        "game_file": str(game_path),
        "time_file": str(time_path),
        "game_user_lines": game_lines,
        "time_user_lines": time_lines,
        "distinct_users": pair_frame.select("user_id").distinct().count(),
        "interaction_rows": pair_frame.count(),
        "distinct_games": pair_frame.select("app_id").distinct().count(),
        "array_length_mismatches": mismatches,
        "invalid_app_ids": invalid_app_ids,
        "duplicate_user_game_pairs": duplicate_pairs,
        "user_mapping": "explicit first field; game/time joined by user_id; game IDs and play-time values paired by within-user array position",
        "time_semantics": "play_time, not calendar timestamp",
    }
    return pair_frame, pair_frame.select("user_id").distinct().cache(), report


def check_edge_equivalence(baseline: DataFrame, graph: DataFrame) -> dict[str, Any]:
    """Fail closed unless graph edge IDs, weights, and neighbor ranks are exact."""
    left = baseline.select(
        F.col("source_app_id").cast("long").alias("src_app_id"),
        F.col("candidate_app_id").cast("long").alias("dst_app_id"),
        F.col("co_purchase_score").cast("double").alias("weight"),
        F.col("neighbor_rank").cast("int").alias("source_rank"),
    )
    right = graph.select("src_app_id", "dst_app_id", "weight", "source_rank")
    baseline_rows, graph_rows = left.count(), right.count()
    left_dups = left.groupBy("src_app_id", "dst_app_id").count().filter(F.col("count") != 1).count()
    right_dups = right.groupBy("src_app_id", "dst_app_id").count().filter(F.col("count") != 1).count()
    baseline_only = left.select("src_app_id", "dst_app_id").join(right.select("src_app_id", "dst_app_id"), ["src_app_id", "dst_app_id"], "left_anti").count()
    graph_only = right.select("src_app_id", "dst_app_id").join(left.select("src_app_id", "dst_app_id"), ["src_app_id", "dst_app_id"], "left_anti").count()
    compared = left.alias("b").join(right.alias("g"), ["src_app_id", "dst_app_id"], "inner")
    weight_diffs = compared.filter(F.col("b.weight") != F.col("g.weight")).count()
    rank_diffs = compared.filter(F.col("b.source_rank") != F.col("g.source_rank")).count()
    max_weight_diff = compared.select(F.max(F.abs(F.col("b.weight") - F.col("g.weight"))).alias("d")).first()["d"] or 0.0
    result = {
        "baseline_edge_rows": baseline_rows,
        "directed_graph_edge_rows": graph_rows,
        "baseline_duplicate_pairs": left_dups,
        "graph_duplicate_pairs": right_dups,
        "baseline_only_pairs": baseline_only,
        "graph_only_pairs": graph_only,
        "weight_differences": weight_diffs,
        "rank_differences": rank_diffs,
        "max_absolute_weight_difference": float(max_weight_diff),
        "passed": baseline_rows == graph_rows and not any([left_dups, right_dups, baseline_only, graph_only, weight_diffs, rank_diffs]),
    }
    if not result["passed"]:
        raise ValueError(f"Directed graph differs from baseline edges; stopping before recommendation work: {result}")
    return result


def inspect_publishers(l2: DataFrame, app_col: str, publisher_col: str) -> dict[str, Any]:
    if l2.schema[publisher_col].dataType.simpleString() != "array<string>":
        raise ValueError(f"Expected array<string> publishers; found {l2.schema[publisher_col].dataType.simpleString()}")
    arrays = l2.select(F.col(app_col).alias("app_id"), F.col(publisher_col).alias("publishers"))
    exploded = arrays.select("app_id", "publishers", F.explode_outer("publishers").alias("publisher"))
    non_null = exploded.filter(F.col("publisher").isNotNull())
    null_elements = exploded.filter(F.col("publisher").isNull() & (F.size("publishers") > 0)).count()
    duplicate_values = non_null.groupBy("app_id", "publisher").count().filter(F.col("count") > 1).count()
    report = {
        "game_rows": arrays.count(),
        "null_arrays": arrays.filter(F.col("publishers").isNull()).count(),
        "empty_arrays": arrays.filter(F.size("publishers") == 0).count(),
        "null_elements_inside_nonempty_arrays": null_elements,
        "exploded_non_null_values": non_null.count(),
        "distinct_raw_strings": non_null.select("publisher").distinct().count(),
        "blank_values": non_null.filter(F.length(F.trim("publisher")) == 0).count(),
        "comma_containing_values": non_null.filter(F.instr("publisher", ",") > 0).count(),
        "whitespace_padded_values": non_null.filter(F.col("publisher") != F.trim("publisher")).count(),
        "control_character_values": non_null.filter(F.col("publisher").rlike("[\\r\\n\\t]")).count(),
        "duplicate_values_within_game": duplicate_values,
        "normalization": "preserve array value; trim and lowercase; namespace as publisher:<value>; never split on commas",
    }
    bad = [key for key in ("null_elements_inside_nonempty_arrays", "blank_values", "whitespace_padded_values", "control_character_values", "duplicate_values_within_game") if report[key]]
    if bad:
        raise ValueError(f"Publisher quality checks failed ({bad}); stopping before feature construction")
    return report


def build_context_edges(l2: DataFrame, edges: DataFrame, columns: dict[str, str]) -> tuple[DataFrame, dict[str, Any]]:
    """Compute IDF-weighted Jaccard only for the saved directed candidate edges."""
    app_col = columns["l2_app_id"]
    metadata = l2.select(F.col(app_col).cast("long").alias("app_id"),
                         F.col(columns["l2_genres"]).alias("genres"),
                         F.col(columns["l2_publishers"]).alias("publishers"))
    n_games = metadata.select("app_id").distinct().count()
    if n_games != 2238:
        raise ValueError(f"Unexpected L2 game count for IDF: {n_games}; expected 2238")

    def typed_features(array_col: str, feature_type: str) -> DataFrame:
        return (
            metadata.select("app_id", F.explode_outer(array_col).alias("raw_value"))
            .withColumn("value", F.lower(F.trim(F.col("raw_value"))))
            .filter(F.col("value").isNotNull() & (F.length("value") > 0))
            .select("app_id", F.concat(F.lit(feature_type + ":"), F.col("value")).alias("feature_id"))
        )

    features = typed_features("genres", "genre").unionByName(typed_features("publishers", "publisher")).dropDuplicates(["app_id", "feature_id"])
    feature_df = features.groupBy("feature_id").agg(F.countDistinct("app_id").alias("df"))
    idf = feature_df.withColumn("idf", F.lit(1.0) + F.log((F.lit(float(n_games + 1))) / (F.col("df") + F.lit(1.0))))
    weighted = features.join(idf.select("feature_id", "idf"), "feature_id", "inner")
    feature_sets = weighted.groupBy("app_id").agg(F.collect_list(F.struct("feature_id", "idf")).alias("features"))
    src_sets = feature_sets.select(F.col("app_id").alias("src_app_id"), F.col("features").alias("src_features"))
    dst_sets = feature_sets.select(F.col("app_id").alias("dst_app_id"), F.col("features").alias("dst_features"))

    candidate_edges = edges.select("src_app_id", "dst_app_id", "weight", "source_rank")
    joined = candidate_edges.join(src_sets, "src_app_id", "left").join(dst_sets, "dst_app_id", "left")
    both = F.coalesce(F.size("src_features"), F.lit(0)) > 0
    both = both & (F.coalesce(F.size("dst_features"), F.lit(0)) > 0)
    intersection = F.array_intersect(F.col("src_features"), F.col("dst_features"))
    union = F.array_union(F.col("src_features"), F.col("dst_features"))
    sum_idf_intersection = F.aggregate(intersection, F.lit(0.0), lambda acc, item: acc + item["idf"])
    sum_idf_union = F.aggregate(union, F.lit(0.0), lambda acc, item: acc + item["idf"])
    result = joined.withColumn("has_source_metadata", F.coalesce(F.size("src_features"), F.lit(0)) > 0)
    result = result.withColumn("has_destination_metadata", F.coalesce(F.size("dst_features"), F.lit(0)) > 0)
    result = result.withColumn("metadata_jaccard", F.when(both & (sum_idf_union > 0), sum_idf_intersection / sum_idf_union).otherwise(F.lit(0.0)))
    result = result.select("src_app_id", "dst_app_id", "weight", "source_rank", "metadata_jaccard", "has_source_metadata", "has_destination_metadata")
    edge_count = result.count()
    missing_dupes = result.groupBy("src_app_id", "dst_app_id").count().filter(F.col("count") != 1).count()
    if edge_count != 125062 or missing_dupes:
        raise ValueError(f"Context similarity edge table is not one-to-one with directed candidates: rows={edge_count}, duplicates={missing_dupes}")
    summary = result.agg(
        F.sum((F.col("has_source_metadata") & F.col("has_destination_metadata")).cast("long")).alias("both_endpoint_metadata_edges"),
        F.sum((F.col("metadata_jaccard") > 0).cast("long")).alias("positive_similarity_edges"),
        F.sum((~(F.col("has_source_metadata") & F.col("has_destination_metadata")).cast("boolean")).cast("long")).alias("missing_endpoint_edges"),
        F.min("metadata_jaccard").alias("min_jaccard"), F.avg("metadata_jaccard").alias("mean_jaccard"), F.max("metadata_jaccard").alias("max_jaccard"),
    ).first().asDict()
    summary.update({"metadata_games_for_idf": n_games, "typed_feature_count": feature_df.count(), "candidate_edges_scored": edge_count, "duplicate_candidate_pairs": missing_dupes})
    return result, summary


def score_user_candidates(history: DataFrame, context_edges: DataFrame, output_path: Path | None) -> DataFrame:
    """Aggregate baseline and metadata-context contributions for reachable candidates."""
    h = history.alias("h")
    e = context_edges.alias("e")
    joined = h.join(e, F.col("h.app_id") == F.col("e.src_app_id"), "inner")
    scores = joined.groupBy(F.col("h.user_id").alias("user_id"), F.col("e.dst_app_id").alias("candidate_app_id")).agg(
        F.sum(F.col("e.weight")).alias("baseline_score"),
        F.sum(F.col("e.weight") * F.col("e.metadata_jaccard")).alias("context_contribution"),
        F.sum((F.col("e.has_source_metadata") & F.col("e.has_destination_metadata")).cast("long")).alias("metadata_covered_history_edges"),
        F.sum((F.col("e.metadata_jaccard") > 0).cast("long")).alias("positive_similarity_history_edges"),
    )
    seen = history.select("user_id", F.col("app_id").alias("candidate_app_id")).distinct()
    eligible = scores.join(seen, ["user_id", "candidate_app_id"], "left_anti").persist(StorageLevel.MEMORY_AND_DISK)
    row_count = eligible.count()
    if row_count == 0:
        raise ValueError("No eligible candidates after seen-item filtering")
    if output_path is not None:
        eligible.write.mode("errorifexists").parquet(str(output_path))
    return eligible


def rank_candidates(candidates: DataFrame, score_col: str, max_k: int = 20) -> DataFrame:
    window = Window.partitionBy("user_id").orderBy(F.desc(score_col), F.asc("candidate_app_id"))
    return candidates.withColumn("rank", F.row_number().over(window)).filter(F.col("rank") <= max_k).select("user_id", "rank", "candidate_app_id", F.col(score_col).alias("score"))


def baseline_prediction_equivalence(predictions: DataFrame, saved_path: Path) -> dict[str, Any]:
    saved = predictions.sparkSession.read.parquet(str(saved_path)).select(
        F.col("user_id").cast("string").alias("user_id"), F.col("rank").cast("int").alias("rank"), F.col("app_id").cast("long").alias("candidate_app_id")
    ).distinct()
    current = predictions.select("user_id", F.col("rank").cast("int").alias("rank"), F.col("candidate_app_id").cast("long").alias("candidate_app_id")).distinct()
    current_only = current.join(saved, ["user_id", "rank", "candidate_app_id"], "left_anti").count()
    saved_only = saved.join(current, ["user_id", "rank", "candidate_app_id"], "left_anti").count()
    users_current, users_saved = current.select("user_id").distinct().count(), saved.select("user_id").distinct().count()
    result = {"current_top20_rows": current.count(), "saved_top20_rows": saved.count(), "current_users": users_current, "saved_users": users_saved, "current_only_ranked_items": current_only, "saved_only_ranked_items": saved_only, "passed": current_only == 0 and saved_only == 0 and users_current == users_saved == 50000}
    if not result["passed"]:
        raise ValueError(f"Regenerated baseline top-20 differs from saved baseline; stopping before validation tuning: {result}")
    return result


def metric_tables(ranked: DataFrame, relevant: DataFrame, users: DataFrame, ks: list[int]) -> tuple[dict[str, Any], DataFrame]:
    relevance = relevant.select("user_id", F.col("app_id").alias("candidate_app_id"))
    metric_frames = []
    summaries: dict[str, Any] = {}
    for k in ks:
        hits = (
            ranked.filter(F.col("rank") <= k)
            .join(relevance, ["user_id", "candidate_app_id"], "inner")
            .withColumn("gain", F.lit(1.0) / (F.log(F.col("rank") + F.lit(1.0)) / F.lit(math.log(2.0))))
            .groupBy("user_id").agg(F.count("*").alias("hits"), F.sum("gain").alias("dcg"))
        )
        relevant_counts = relevant.groupBy("user_id").agg(F.countDistinct("app_id").alias("relevant_count"))
        per_user = users.join(relevant_counts, "user_id", "left").join(hits, "user_id", "left").fillna({"relevant_count": 0, "hits": 0, "dcg": 0.0})
        per_user = per_user.withColumn("precision", F.col("hits") / F.lit(float(k)))
        per_user = per_user.withColumn("recall", F.when(F.col("relevant_count") > 0, F.col("hits") / F.col("relevant_count")).otherwise(0.0))
        idcg_expr = f"aggregate(sequence(1, greatest(1, least(relevant_count, {k}))), cast(0.0 as double), (acc, i) -> acc + 1.0 / log2(i + 1))"
        per_user = per_user.withColumn("idcg", F.when(F.col("relevant_count") > 0, F.expr(idcg_expr)).otherwise(F.lit(0.0)))
        per_user = per_user.withColumn("ndcg", F.when(F.col("idcg") > 0, F.col("dcg") / F.col("idcg")).otherwise(0.0))
        means = per_user.agg(F.avg("precision").alias("precision"), F.avg("recall").alias("recall"), F.avg("ndcg").alias("ndcg"), F.count("*").alias("evaluated_users")).first().asDict()
        summaries[str(k)] = {key: (int(value) if key == "evaluated_users" else float(value)) for key, value in means.items()}
        metric_frames.append(per_user.select("user_id", "relevant_count", "hits", "dcg", "idcg", "precision", "recall", "ndcg").withColumn("k", F.lit(k)))
    return summaries, metric_frames[0].unionByName(metric_frames[1]) if len(metric_frames) == 2 else metric_frames[0]


def coverage_report(candidates: DataFrame, users: DataFrame, relevant: DataFrame) -> tuple[dict[str, Any], DataFrame]:
    candidate_counts = candidates.groupBy("user_id").agg(F.countDistinct("candidate_app_id").alias("candidate_count"))
    per_user = users.join(candidate_counts, "user_id", "left").fillna({"candidate_count": 0})
    total_users = per_user.count()
    nonempty = per_user.filter(F.col("candidate_count") > 0).count()
    enough20 = per_user.filter(F.col("candidate_count") >= 20).count()
    candidate_keys = candidates.select("user_id", F.col("candidate_app_id").alias("app_id")).distinct()
    matched_targets = relevant.join(candidate_keys, ["user_id", "app_id"], "left_semi")
    total_targets = relevant.count()
    target_hits = matched_targets.count()
    per_user_targets = relevant.groupBy("user_id").agg(F.countDistinct("app_id").alias("relevant_count")).join(
        matched_targets.groupBy("user_id").agg(F.countDistinct("app_id").alias("target_candidates")), "user_id", "left"
    ).fillna({"target_candidates": 0})
    user_any_target = per_user_targets.filter(F.col("target_candidates") > 0).count()
    dist_row = per_user.agg(F.min("candidate_count").alias("min"), F.expr("percentile_approx(candidate_count, 0.5)").alias("median"), F.expr("percentile_approx(candidate_count, 0.9)").alias("p90"), F.max("candidate_count").alias("max")).first().asDict()
    per_user_coverage = (
        per_user.join(per_user_targets, "user_id", "left")
        .fillna({"relevant_count": 0, "target_candidates": 0})
        .withColumn("has_candidate", F.col("candidate_count") > 0)
        .withColumn("target_candidate_recall", F.when(F.col("relevant_count") > 0, F.col("target_candidates") / F.col("relevant_count")).otherwise(0.0))
    )
    summary = {
        "evaluation_users": total_users,
        "users_with_at_least_one_candidate": nonempty,
        "user_candidate_coverage": nonempty / total_users if total_users else 0.0,
        "users_with_at_least_20_candidates": enough20,
        "users_with_at_least_20_candidate_coverage": enough20 / total_users if total_users else 0.0,
        "candidate_count_per_user_min_median_p90_max": [int(dist_row[k]) for k in ("min", "median", "p90", "max")],
        "heldout_target_pairs": total_targets,
        "heldout_targets_in_candidate_universe": target_hits,
        "heldout_target_candidate_coverage": target_hits / total_targets if total_targets else 0.0,
        "users_with_at_least_one_reachable_heldout_target": user_any_target,
        "user_target_coverage": user_any_target / total_users if total_users else 0.0,
    }
    return summary, per_user_coverage


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="config/stage_a_metadata_context_v1.json")
    args = parser.parse_args()
    config_path = resolve(BASE, args.config)
    config = json.loads(config_path.read_text(encoding="utf-8"))
    paths = {key: resolve(BASE, value) for key, value in config["paths"].items()}
    output_dir = paths["output_root"] / config["output_name"]
    if output_dir.exists():
        raise FileExistsError(f"Refusing to overwrite Stage A output: {output_dir}")
    output_dir.mkdir(parents=True)
    configure_logging(output_dir / "execution.log")
    write_json({"config": config, "config_path": str(config_path)}, output_dir / "configuration_used.json")
    run_started = time.perf_counter()
    timings: dict[str, float] = {}
    report: dict[str, Any] = {"status": "RUNNING", "created_utc": datetime.now(timezone.utc).isoformat(), "config_path": str(config_path), "output_dir": str(output_dir)}

    spark = (SparkSession.builder.appName("StageA_MetadataContextRecommender")
             .master("local[2]").config("spark.driver.memory", "4g")
             .config("spark.sql.shuffle.partitions", "16")
             .config("spark.sql.adaptive.enabled", "true").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    report["runtime_environment"] = {"python": sys.version.split()[0], "spark": spark.version, "java_home": os.environ.get("JAVA_HOME"), "os": platform.platform(), "master": "local[2]", "driver_memory": "4g", "shuffle_partitions": 16}
    try:
        t = time.perf_counter()
        l1 = spark.read.parquet(str(paths["l1_parquet"]))
        l2 = spark.read.parquet(str(paths["l2_parquet"]))
        graph_edges = spark.read.parquet(str(paths["directed_graph_root"] / "edges_parquet"))
        baseline_edges = spark.read.parquet(str(paths["shared_audience_edges"]))
        saved_recs = paths["saved_baseline_recommendations"]
        assert_columns(l1, ["user_id", "app_id"], "L1 Parquet")
        assert_columns(l2, ["app_id", "genres", "publishers"], "L2 Parquet")
        assert_columns(graph_edges, ["src_app_id", "dst_app_id", "weight", "source_rank"], "directed graph edges")
        assert_columns(baseline_edges, ["source_app_id", "candidate_app_id", "co_purchase_score", "neighbor_rank"], "saved baseline edges")
        edge_check = check_edge_equivalence(baseline_edges, graph_edges)
        publisher_quality = inspect_publishers(l2, "app_id", "publishers")

        validation_pairs, validation_users, validation_split = read_split(spark, paths["validation_game"], paths["validation_time"], "validation")
        test_pairs_raw, test_users, test_split = read_split(spark, paths["test_game"], paths["test_time"], "test")
        expected_users = int(config["expected_users_per_split"])
        expected_rows = int(config["expected_interactions_per_split"])
        for split_report in (validation_split, test_split):
            if split_report["distinct_users"] != expected_users or split_report["interaction_rows"] != expected_rows:
                raise ValueError(f"Unexpected {split_report['split']} split cardinality: {split_report}")

        history_pairs = l1.select(F.col("user_id").cast("string").alias("user_id"), F.col("app_id").cast("long").alias("app_id")).dropDuplicates(["user_id", "app_id"]).cache()
        train_valid_overlap = history_pairs.join(validation_pairs, ["user_id", "app_id"], "inner").count()
        test_overlap = history_pairs.join(test_pairs_raw, ["user_id", "app_id"], "inner")
        test_overlap_count = test_overlap.count()
        expected_overlap = config["known_test_train_overlap"]
        expected_overlap_rows = test_overlap.filter((F.col("user_id") == expected_overlap["user_id"]) & (F.col("app_id") == int(expected_overlap["app_id"]))).count()
        valid_test_overlap = validation_pairs.join(test_pairs_raw, ["user_id", "app_id"], "inner").count()
        if train_valid_overlap != 0 or test_overlap_count != 1 or expected_overlap_rows != 1 or valid_test_overlap != 0:
            raise ValueError(f"Split leakage integrity mismatch: train_validation={train_valid_overlap}, train_test={test_overlap_count}, known_pair={expected_overlap_rows}, validation_test={valid_test_overlap}")
        test_pairs = test_pairs_raw.join(history_pairs, ["user_id", "app_id"], "left_anti").cache()
        validation_pairs = validation_pairs.join(history_pairs, ["user_id", "app_id"], "left_anti").cache()
        if test_pairs.select("user_id").distinct().count() != expected_users:
            raise ValueError("Excluding known train/test overlap changed the expected 50,000-user test cohort")

        split_report = {
            "validation": validation_split,
            "test": test_split,
            "train_validation_overlapping_pairs": train_valid_overlap,
            "train_test_overlapping_pairs": test_overlap_count,
            "excluded_known_test_pair": expected_overlap,
            "validation_test_overlapping_pairs": valid_test_overlap,
            "test_relevance_pairs_after_exclusion": test_pairs.count(),
            "validation_relevance_pairs_after_exclusion": validation_pairs.count(),
        }
        report["input_validation"] = {"edge_equivalence": edge_check, "publisher_quality": publisher_quality, "split_integrity": split_report}
        write_json(report, output_dir / "validation_report.json")
        timings["input_edge_split_preflight_seconds"] = round(time.perf_counter() - t, 3)
        LOG.info("Preflight passed: edge equivalence, publisher checks, keyed split integrity.")

        # Regenerate the original baseline top-20 before validation tuning.
        # This checks ranking provenance without consulting held-out labels.
        test_history = history_pairs.join(test_users, "user_id", "inner")
        t = time.perf_counter()
        baseline_candidates = score_user_candidates(test_history, graph_edges.select(
            F.col("src_app_id").cast("long").alias("src_app_id"), F.col("dst_app_id").cast("long").alias("dst_app_id"),
            F.col("weight").cast("double").alias("weight"), F.col("source_rank").cast("int").alias("source_rank"),
            F.lit(0.0).alias("metadata_jaccard"), F.lit(False).alias("has_source_metadata"), F.lit(False).alias("has_destination_metadata")), None)
        baseline_top20 = rank_candidates(baseline_candidates, "baseline_score", 20).persist(StorageLevel.MEMORY_AND_DISK)
        top20_check = baseline_prediction_equivalence(baseline_top20, saved_recs)
        report["input_validation"]["saved_baseline_top20_equivalence"] = top20_check
        write_json(report, output_dir / "validation_report.json")
        timings["baseline_prediction_equivalence_seconds"] = round(time.perf_counter() - t, 3)
        baseline_candidates.unpersist()
        baseline_top20.unpersist()
        LOG.info("Saved baseline top-20 identity verified for all 50,000 test users.")

        # Publisher strings were checked above. Build typed, normalized features
        # and calculate Jw only for the 125,062 directed candidate edges.
        t = time.perf_counter()
        edge_context, context_report = build_context_edges(l2, graph_edges.select(
            F.col("src_app_id").cast("long").alias("src_app_id"), F.col("dst_app_id").cast("long").alias("dst_app_id"),
            F.col("weight").cast("double").alias("weight"), F.col("source_rank").cast("int").alias("source_rank")),
            {"l2_app_id": "app_id", "l2_genres": "genres", "l2_publishers": "publishers"})
        edge_context.write.mode("errorifexists").parquet(str(output_dir / "directed_edge_metadata_jaccard_parquet"))
        timings["metadata_context_edge_scoring_seconds"] = round(time.perf_counter() - t, 3)
        report["metadata_context"] = context_report

        all_eval_users = validation_users.unionByName(test_users).distinct().cache()
        histories = history_pairs.join(all_eval_users, "user_id", "inner").cache()
        history_count = histories.count()
        feature_apps = l2.select(F.col("app_id").cast("long").alias("app_id")).distinct()
        history_with_metadata = histories.join(feature_apps, "app_id", "left_semi").count()
        report["user_history_metadata_coverage"] = {
            "heldout_user_union": all_eval_users.count(),
            "l1_history_interactions": history_count,
            "history_interactions_with_l2_game_metadata": history_with_metadata,
            "history_interaction_metadata_coverage": history_with_metadata / history_count if history_count else 0.0,
            "distinct_history_game_ids_without_l2_metadata": histories.select("app_id").distinct().join(feature_apps, "app_id", "left_anti").count(),
        }

        # One common user-candidate score table powers both methods. Candidate
        # support is exactly the original directed-neighbor reachable universe.
        t = time.perf_counter()
        context_candidate_scores = score_user_candidates(histories, edge_context, output_dir / "user_candidate_scores_parquet").persist(StorageLevel.MEMORY_AND_DISK)
        candidate_generation_seconds = round(time.perf_counter() - t, 3)
        timings["common_candidate_generation_seconds"] = candidate_generation_seconds

        validation_candidates = context_candidate_scores.join(validation_users, "user_id", "inner").persist(StorageLevel.MEMORY_AND_DISK)
        test_candidates = context_candidate_scores.join(test_users, "user_id", "inner").persist(StorageLevel.MEMORY_AND_DISK)
        test_baseline_top20 = rank_candidates(test_candidates, "baseline_score", 20).persist(StorageLevel.MEMORY_AND_DISK)
        # This should equal the earlier preflight ranking, even with context columns attached.
        final_prediction_check = baseline_prediction_equivalence(test_baseline_top20, saved_recs)
        if not final_prediction_check["passed"]:
            raise ValueError("Baseline prediction changed after context feature join")

        validation_metrics_by_alpha: list[dict[str, Any]] = []
        selected_alpha = None
        best_ndcg = -1.0
        t = time.perf_counter()
        for alpha in config["alphas"]:
            alpha = round(float(alpha), 1)
            scored = validation_candidates.withColumn("enhanced_score", F.col("baseline_score") + F.lit(alpha) * F.col("context_contribution"))
            ranked = rank_candidates(scored, "enhanced_score", 20)
            metrics, _ = metric_tables(ranked, validation_pairs, validation_users, config["k_values"])
            row = {"alpha": alpha, "metrics": metrics}
            validation_metrics_by_alpha.append(row)
            ndcg20 = metrics["20"]["ndcg"]
            # Deterministic tie-break: if validation NDCG@20 is identical, keep
            # the smaller alpha (the less context-influenced option).
            if ndcg20 > best_ndcg + 1e-15 or (abs(ndcg20 - best_ndcg) <= 1e-15 and (selected_alpha is None or alpha < selected_alpha)):
                best_ndcg, selected_alpha = ndcg20, alpha
            LOG.info("Validation alpha=%.1f NDCG@20=%.10f Recall@20=%.10f", alpha, ndcg20, metrics["20"]["recall"])
        if selected_alpha is None:
            raise RuntimeError("No validation alpha result was produced")
        timings["validation_alpha_selection_seconds"] = round(time.perf_counter() - t, 3)
        validation_selection = {"selection_metric": "mean validation NDCG@20", "selected_alpha": selected_alpha, "selected_validation_ndcg_at_20": best_ndcg, "tie_break": "smaller alpha on equal NDCG@20", "grid": validation_metrics_by_alpha}
        write_json(validation_selection, output_dir / "validation_alpha_selection.json")
        with (output_dir / "validation_alpha_metrics.csv").open("w", newline="", encoding="utf-8") as file:
            writer = csv.writer(file)
            writer.writerow(["alpha", "precision_at_10", "recall_at_10", "ndcg_at_10", "precision_at_20", "recall_at_20", "ndcg_at_20"])
            for item in validation_metrics_by_alpha:
                a, m = item["alpha"], item["metrics"]
                writer.writerow([a, m["10"]["precision"], m["10"]["recall"], m["10"]["ndcg"], m["20"]["precision"], m["20"]["recall"], m["20"]["ndcg"]])
        LOG.info("Alpha frozen at %.1f from validation NDCG@20.", selected_alpha)

        # Test labels are first used here, once alpha is frozen. Both model arms
        # share the same eligible candidates, histories, seen filter, and users.
        baseline_eval_started = time.perf_counter()
        baseline_ranked = rank_candidates(test_candidates, "baseline_score", 20).persist(StorageLevel.MEMORY_AND_DISK)
        baseline_ranked.count()
        baseline_test_metrics, baseline_user_metrics = metric_tables(baseline_ranked, test_pairs, test_users, config["k_values"])
        baseline_test_runtime = round(time.perf_counter() - baseline_eval_started, 3)
        enhanced_eval_started = time.perf_counter()
        enhanced_test_candidates = test_candidates.withColumn("enhanced_score", F.col("baseline_score") + F.lit(selected_alpha) * F.col("context_contribution"))
        enhanced_ranked = rank_candidates(enhanced_test_candidates, "enhanced_score", 20).persist(StorageLevel.MEMORY_AND_DISK)
        enhanced_ranked.count()
        enhanced_test_metrics, enhanced_user_metrics = metric_tables(enhanced_ranked, test_pairs, test_users, config["k_values"])
        enhanced_test_runtime = round(time.perf_counter() - enhanced_eval_started, 3)

        # Verify the original baseline metrics after the test evaluation; this
        # comparison is diagnostic only and never feeds alpha selection.
        expected_metrics = config["metrics"]["test_baseline_expected"]
        tolerance = float(config["baseline_metric_tolerance"])
        metric_diffs = {}
        for k in config["k_values"]:
            for metric_name, key in [("precision", "precision"), ("recall", "recall"), ("ndcg", "ndcg")]:
                report_key = f"{metric_name}_at_{k}"
                delta = abs(baseline_test_metrics[str(k)][key] - float(expected_metrics[report_key]))
                metric_diffs[report_key] = delta
        if any(delta > tolerance for delta in metric_diffs.values()):
            raise ValueError(f"Regenerated baseline test metrics do not reproduce saved verified metrics within {tolerance}: {metric_diffs}")

        base_cov, test_per_user_coverage = coverage_report(test_candidates, test_users, test_pairs)
        valid_cov, validation_per_user_coverage = coverage_report(validation_candidates, validation_users, validation_pairs)
        test_per_user_coverage.write.mode("errorifexists").parquet(str(output_dir / "test_per_user_candidate_coverage_parquet"))
        validation_per_user_coverage.write.mode("errorifexists").parquet(str(output_dir / "validation_per_user_candidate_coverage_parquet"))
        context_candidate_rows = context_candidate_scores.agg(
            F.sum((F.col("metadata_covered_history_edges") > 0).cast("long")).alias("metadata_supported_candidate_pairs"),
            F.sum((F.col("positive_similarity_history_edges") > 0).cast("long")).alias("positive_similarity_candidate_pairs"),
            F.count("*").alias("all_user_candidate_pairs"),
        ).first().asDict()
        report["recommendation_results"] = {
            "method": "IDF-weighted metadata-context enhancement of the shared-audience score",
            "formula": "sum_i w_ij * (1 + alpha * Jw(i,j)); implemented as baseline_score + alpha * sum_i(w_ij * Jw(i,j))",
            "selected_alpha": selected_alpha,
            "same_directed_candidate_universe": True,
            "test_baseline_metrics": baseline_test_metrics,
            "test_enhanced_metrics": enhanced_test_metrics,
            "test_metric_difference_enhanced_minus_baseline": {
                str(k): {metric: enhanced_test_metrics[str(k)][metric] - baseline_test_metrics[str(k)][metric] for metric in ("precision", "recall", "ndcg")}
                for k in config["k_values"]
            },
            "baseline_prediction_equivalence": final_prediction_check,
            "baseline_metric_reproduction_absolute_differences": metric_diffs,
            "baseline_metrics_passed_tolerance": True,
            "test_candidate_coverage": base_cov,
            "validation_candidate_coverage": valid_cov,
            "user_candidate_metadata_coverage": {
                "metadata_supported_user_candidate_pairs": int(context_candidate_rows["metadata_supported_candidate_pairs"] or 0),
                "positive_similarity_user_candidate_pairs": int(context_candidate_rows["positive_similarity_candidate_pairs"] or 0),
                "all_user_candidate_pairs": int(context_candidate_rows["all_user_candidate_pairs"] or 0),
                "metadata_supported_fraction": (context_candidate_rows["metadata_supported_candidate_pairs"] or 0) / context_candidate_rows["all_user_candidate_pairs"],
                "positive_similarity_fraction": (context_candidate_rows["positive_similarity_candidate_pairs"] or 0) / context_candidate_rows["all_user_candidate_pairs"],
            },
            "test_runtime_seconds": {"baseline_rank_and_metrics": baseline_test_runtime, "enhanced_rank_and_metrics": enhanced_test_runtime},
        }
        baseline_user_metrics.write.mode("errorifexists").parquet(str(output_dir / "test_baseline_per_user_metrics_parquet"))
        enhanced_user_metrics.write.mode("errorifexists").parquet(str(output_dir / "test_enhanced_per_user_metrics_parquet"))
        baseline_ranked.write.mode("errorifexists").parquet(str(output_dir / "test_baseline_ranked_parquet"))
        enhanced_ranked.write.mode("errorifexists").parquet(str(output_dir / "test_enhanced_ranked_parquet"))
        report["status"] = "COMPLETED"
        report["runtime_seconds"] = {**timings, "test_baseline_rank_and_metrics_seconds": baseline_test_runtime, "test_enhanced_rank_and_metrics_seconds": enhanced_test_runtime, "end_to_end_seconds": round(time.perf_counter() - run_started, 3)}
        report["finished_utc"] = datetime.now(timezone.utc).isoformat()
        report["inputs"] = {key: str(value) for key, value in paths.items()}
        write_json(report, output_dir / "run_report.json")
        write_json(report, output_dir / "validation_report.json")
        LOG.info("Stage A completed. Selected alpha=%.1f; test enhanced NDCG@20=%.8f, Recall@20=%.8f", selected_alpha, enhanced_test_metrics["20"]["ndcg"], enhanced_test_metrics["20"]["recall"])
        print(json.dumps({"status": report["status"], "output_dir": str(output_dir), "selected_alpha": selected_alpha, "test_baseline": baseline_test_metrics, "test_enhanced": enhanced_test_metrics, "runtime_seconds": report["runtime_seconds"]}, indent=2))
    except Exception as exc:
        report["status"] = "FAILED"
        report["failure"] = f"{type(exc).__name__}: {exc}"
        report["runtime_seconds"] = {**timings, "end_to_end_seconds": round(time.perf_counter() - run_started, 3)}
        report["finished_utc"] = datetime.now(timezone.utc).isoformat()
        write_json(report, output_dir / "run_report.json")
        LOG.exception("Stage A stopped: %s", exc)
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
