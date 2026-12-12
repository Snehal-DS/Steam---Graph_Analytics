"""Evaluate a metadata-context extension on the fixed directed baseline graph.

This is deliberately an evaluation runner, not a graph builder. It verifies
the saved directed edges against the baseline, validates the keyed raw splits,
and checks baseline top-20 identity before any validation alpha selection.
"""

from __future__ import annotations

import argparse
import csv
import ctypes
import hashlib
import json
import logging
import math
import os
import platform
import sys
import tempfile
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


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def input_manifest(path: Path) -> list[dict[str, Any]]:
    files = [path] if path.is_file() else sorted(item for item in path.rglob("*") if item.is_file())
    return [{"path": str(item), "bytes": item.stat().st_size, "modified": datetime.fromtimestamp(item.stat().st_mtime).isoformat()} for item in files]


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
        # AppIDs stay integer typed to match L1 and Variant A's saved edges.
        .withColumn("app_id", F.col("app_text").cast("int"))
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


def inspect_string_array(l2: DataFrame, app_col: str, array_col: str) -> dict[str, Any]:
    """Check string-array metadata before turning values into typed features."""
    if l2.schema[array_col].dataType.simpleString() != "array<string>":
        raise ValueError(f"Expected array<string> for {array_col}; found {l2.schema[array_col].dataType.simpleString()}")
    arrays = l2.select(F.col(app_col).alias("app_id"), F.col(array_col).alias("values"))
    exploded = arrays.select("app_id", "values", F.explode_outer("values").alias("value"))
    non_null = exploded.filter(F.col("value").isNotNull())
    null_elements = exploded.filter(F.col("value").isNull() & (F.size("values") > 0)).count()
    duplicate_values = non_null.groupBy("app_id", "value").count().filter(F.col("count") > 1).count()
    report = {
        "metadata_array": array_col,
        "game_rows": arrays.count(),
        "null_arrays": arrays.filter(F.col("values").isNull()).count(),
        "empty_arrays": arrays.filter(F.size("values") == 0).count(),
        "null_elements_inside_nonempty_arrays": null_elements,
        "exploded_non_null_values": non_null.count(),
        "distinct_raw_strings": non_null.select("value").distinct().count(),
        "blank_values": non_null.filter(F.length(F.trim("value")) == 0).count(),
        "comma_containing_values": non_null.filter(F.instr("value", ",") > 0).count(),
        "whitespace_padded_values": non_null.filter(F.col("value") != F.trim("value")).count(),
        "control_character_values": non_null.filter(F.col("value").rlike("[\\r\\n\\t]")).count(),
        "duplicate_values_within_game": duplicate_values,
        "normalization": f"trim and lowercase each array value; namespace as {array_col[:-1] if array_col.endswith('s') else array_col}:<value>; never split on commas",
    }
    bad = [key for key in ("null_elements_inside_nonempty_arrays", "blank_values", "whitespace_padded_values", "control_character_values", "duplicate_values_within_game") if report[key]]
    if bad:
        raise ValueError(f"Publisher quality checks failed ({bad}); stopping before feature construction")
    return report


def build_context_edges(l2: DataFrame, edges: DataFrame, columns: dict[str, str]) -> tuple[DataFrame, dict[str, Any]]:
    """Compute IDF-weighted Jaccard only for the saved directed candidate edges."""
    app_col = columns["l2_app_id"]
    metadata = l2.select(F.col(app_col).cast("int").alias("app_id"),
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
    null_jaccard = result.filter(F.col("metadata_jaccard").isNull() | F.isnan("metadata_jaccard")).count()
    out_of_range_jaccard = result.filter((F.col("metadata_jaccard") < 0.0) | (F.col("metadata_jaccard") > 1.0)).count()
    if edge_count != 125062 or missing_dupes or null_jaccard or out_of_range_jaccard:
        raise ValueError(f"Context similarity edge table is not one-to-one with directed candidates: rows={edge_count}, duplicates={missing_dupes}")
    summary = result.agg(
        F.sum((F.col("has_source_metadata") & F.col("has_destination_metadata")).cast("long")).alias("both_endpoint_metadata_edges"),
        F.sum((F.col("metadata_jaccard") > 0).cast("long")).alias("positive_similarity_edges"),
        F.sum((~(F.col("has_source_metadata") & F.col("has_destination_metadata")).cast("boolean")).cast("long")).alias("missing_endpoint_edges"),
        F.min("metadata_jaccard").alias("min_jaccard"), F.avg("metadata_jaccard").alias("mean_jaccard"), F.max("metadata_jaccard").alias("max_jaccard"),
    ).first().asDict()
    summary.update({"metadata_games_for_idf": n_games, "typed_feature_count": feature_df.count(), "candidate_edges_scored": edge_count, "duplicate_candidate_pairs": missing_dupes, "null_or_nan_jaccard_values": null_jaccard, "out_of_range_jaccard_values": out_of_range_jaccard})
    return result, summary


def score_variant_a_baseline(history: DataFrame, edges: DataFrame) -> DataFrame:
    """Reproduce Variant A's original score aggregation exactly.

    Keep this aggregation limited to the original score column. Adding other
    aggregate expressions here can change Spark's physical aggregation plan
    and the floating-point summation order.
    """
    h = history.alias("h")
    e = edges.select(
        F.col("src_app_id").alias("source_app_id"),
        F.col("dst_app_id").alias("candidate_app_id"),
        F.col("weight").alias("co_purchase_score"),
    ).alias("n")
    return (
        h.join(e, F.col("h.app_id") == F.col("n.source_app_id"), "inner")
        .select(
            F.col("h.user_id").alias("user_id"),
            F.col("n.candidate_app_id").alias("candidate_app_id"),
            F.col("n.co_purchase_score").alias("score"),
        )
        .groupBy("user_id", "candidate_app_id")
        .agg(F.sum("score").alias("baseline_score"))
    )


def score_context_contribution(history: DataFrame, context_edges: DataFrame) -> DataFrame:
    """Calculate C(u,j)=sum_i(w_ij*Jw(i,j)) separately from baseline B."""
    h, e = history.alias("h"), context_edges.alias("e")
    return (
        h.join(e, F.col("h.app_id") == F.col("e.src_app_id"), "inner")
        .groupBy(F.col("h.user_id").alias("user_id"), F.col("e.dst_app_id").alias("candidate_app_id"))
        .agg(F.sum(F.col("e.weight") * F.col("e.metadata_jaccard")).alias("context_contribution"))
    )


def combine_score_components(baseline: DataFrame, context: DataFrame) -> DataFrame:
    """Join B and C only after each has been independently aggregated."""
    return (
        baseline.join(context, ["user_id", "candidate_app_id"], "left")
        .fillna({"context_contribution": 0.0})
        .withColumn("enhanced_score", F.col("baseline_score") + F.lit(0.0) * F.col("context_contribution"))
    )


def exact_score_equivalence(reference: DataFrame, candidate: DataFrame, label: str) -> dict[str, Any]:
    """Fail closed on any missing/extra candidate or unrounded score change."""
    keys = ["user_id", "candidate_app_id"]
    left = reference.select(*keys, F.col("baseline_score").alias("reference_score"))
    right = candidate.select(*keys, F.col("enhanced_score").alias("candidate_score"))
    left_count, right_count = left.count(), right.count()
    left_only = left.select(*keys).join(right.select(*keys), keys, "left_anti").count()
    right_only = right.select(*keys).join(left.select(*keys), keys, "left_anti").count()
    joined = left.join(right, keys, "inner")
    score_differences = joined.filter(F.col("reference_score") != F.col("candidate_score")).count()
    max_abs = joined.select(F.max(F.abs(F.col("reference_score") - F.col("candidate_score"))).alias("m")).first()["m"] or 0.0
    result = {"comparison": label, "reference_candidate_rows": left_count, "candidate_candidate_rows": right_count,
              "reference_only_candidates": left_only, "candidate_only_candidates": right_only,
              "exact_score_differences": score_differences, "max_absolute_score_difference": float(max_abs),
              "passed": left_count == right_count and not any([left_only, right_only, score_differences])}
    if not result["passed"]:
        raise ValueError(f"Exact candidate-score equivalence failed: {result}")
    return result


def exact_candidate_key_equivalence(left_frame: DataFrame, right_frame: DataFrame, label: str) -> dict[str, Any]:
    """Check exact candidate-key identity without comparing score values."""
    keys = ["user_id", "candidate_app_id"]
    left, right = left_frame.select(*keys).distinct(), right_frame.select(*keys).distinct()
    left_count, right_count = left.count(), right.count()
    left_only = left.join(right, keys, "left_anti").count()
    right_only = right.join(left, keys, "left_anti").count()
    result = {"comparison": label, "left_candidate_pairs": left_count, "right_candidate_pairs": right_count,
              "left_only": left_only, "right_only": right_only,
              "passed": left_count == right_count and left_only == 0 and right_only == 0}
    if not result["passed"]:
        raise ValueError(f"Candidate-universe equivalence failed: {result}")
    return result


def exact_ranked_equivalence(reference: DataFrame, candidate: DataFrame, label: str) -> dict[str, Any]:
    """Compare rank, item, and exact unrounded score for every ranked row."""
    keys = ["user_id", "rank", "candidate_app_id"]
    left = reference.select(*keys, F.col("score").cast("double").alias("left_score"))
    right = candidate.select(*keys, F.col("score").cast("double").alias("right_score"))
    left_count, right_count = left.count(), right.count()
    left_only = left.select(*keys).join(right.select(*keys), keys, "left_anti").count()
    right_only = right.select(*keys).join(left.select(*keys), keys, "left_anti").count()
    joined = left.join(right, keys, "inner")
    score_diffs = joined.filter(F.col("left_score") != F.col("right_score")).count()
    result = {"comparison": label, "reference_rows": left_count, "candidate_rows": right_count,
              "reference_only_ranked_rows": left_only, "candidate_only_ranked_rows": right_only,
              "exact_score_differences": score_diffs,
              "passed": left_count == right_count and not any([left_only, right_only, score_diffs])}
    if not result["passed"]:
        raise ValueError(f"Exact ranked-output equivalence failed: {result}")
    return result


def rank_candidates(candidates: DataFrame, score_col: str, max_k: int = 20) -> DataFrame:
    window = Window.partitionBy("user_id").orderBy(F.desc(score_col), F.asc("candidate_app_id"))
    return candidates.withColumn("rank", F.row_number().over(window)).filter(F.col("rank") <= max_k).select("user_id", "rank", "candidate_app_id", F.col(score_col).alias("score"))


def historical_saved_difference(variant_a_predictions: DataFrame, saved_path: Path, output_path: Path) -> dict[str, Any]:
    """Record saved-artifact substitutions without treating it as an oracle."""
    saved = variant_a_predictions.sparkSession.read.parquet(str(saved_path)).select(
        F.col("user_id").cast("string").alias("user_id"),
        F.col("rank").cast("int").alias("rank"),
        F.col("app_id").cast("long").alias("saved_app_id"),
    )
    current = variant_a_predictions.select(
        "user_id", F.col("rank").cast("int").alias("rank"),
        F.col("candidate_app_id").cast("long").alias("variant_a_app_id"),
    )
    changes = saved.join(current, ["user_id", "rank"], "full")
    changes = changes.filter(F.col("saved_app_id").isNull() | F.col("variant_a_app_id").isNull() | (F.col("saved_app_id") != F.col("variant_a_app_id")))
    changes.write.mode("errorifexists").parquet(str(output_path))
    return {
        "comparison": "approved top-level saved recommendation artifact vs current Variant A reconstruction",
        "historical_execution_manifest_verified": False,
        "substitution_rank_rows": changes.count(),
        "affected_users": changes.select("user_id").distinct().count(),
        "details_path": str(output_path),
        "interpretation": "reconstruction discrepancy only; does not establish historical generator provenance",
    }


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


def short_windows_path(path: Path) -> str:
    """Use a space-free Windows path for Spark's batch launcher temp files."""
    buffer = ctypes.create_unicode_buffer(32768)
    length = ctypes.windll.kernel32.GetShortPathNameW(str(path), buffer, len(buffer))
    if not length or length >= len(buffer):
        raise OSError(f"Could not get a short path for Spark runtime directory: {path}")
    return buffer.value


def configure_spark_windows_runtime(output_dir: Path) -> str:
    """Keep Spark launcher temp files local to this new run and the project venv."""
    temp_dir = output_dir / "launcher_temp"
    temp_dir.mkdir(parents=True, exist_ok=False)
    short_temp = short_windows_path(temp_dir)
    spark_home = Path(sys.executable).parents[1] / "Lib" / "site-packages" / "pyspark"
    os.environ["SPARK_HOME"] = short_windows_path(spark_home)
    os.environ["TEMP"] = short_temp
    os.environ["TMP"] = short_temp
    tempfile.tempdir = short_temp
    return short_temp


def write_experiment_report(report: dict[str, Any], output_path: Path) -> None:
    """Write a short human-readable record from the measured run report."""
    result = report["recommendation_results"]
    lines = [
        "# Stage A v3: Metadata-Context Recommendation Experiment",
        "",
        f"Status: **{report['status']}**",
        "",
        "## Method and validation selection",
        "",
        f"Formula: `{result['formula']}`",
        f"Selected alpha: **{result['selected_alpha']}**, chosen on validation mean NDCG@20 only.",
        "Validation tie rule: smaller alpha when NDCG@20 ties. Test labels were first used after alpha was frozen.",
        "Typed features: genre and publisher only. Missing metadata uses J=0. Similarity was computed only for existing directed edges.",
        "",
        "## Test results",
        "",
        "| Metric | Variant A baseline | Metadata context | Change |",
        "|---|---:|---:|---:|",
    ]
    baseline, enhanced = result["test_baseline_metrics"], result["test_enhanced_metrics"]
    for k in (10, 20):
        for metric, label in (("precision", "Precision"), ("recall", "Recall"), ("ndcg", "NDCG")):
            old, new = baseline[str(k)][metric], enhanced[str(k)][metric]
            lines.append(f"| {label}@{k} | {old:.10f} | {new:.10f} | {new-old:+.10f} ({result['test_metric_direction'][str(k)][metric]}) |")
    lines.extend([
        "",
        "All metrics average over the complete 50,000-user test cohort. Recall divides by each user's held-out relevant items after the established train/test overlap exclusion; NDCG uses the same per-user ideal ranking denominator in both arms.",
        "",
        "## Candidate and metadata coverage",
        "",
        f"Test candidate coverage: `{json.dumps(result['test_candidate_coverage'], sort_keys=True)}`",
        f"Test metadata coverage: `{json.dumps(result['test_candidate_metadata_coverage'], sort_keys=True)}`",
        f"Validation candidate coverage: `{json.dumps(result['validation_candidate_coverage'], sort_keys=True)}`",
        f"Validation metadata coverage: `{json.dumps(result['validation_candidate_metadata_coverage'], sort_keys=True)}`",
        "",
        "## Exact baseline gate and provenance",
        "",
        f"Alpha-zero exact candidate score gate: `{json.dumps(report['input_validation']['alpha_zero_exact_gate']['test_score_equivalence'], sort_keys=True)}`",
        f"Alpha-zero exact Top-20 gate: `{json.dumps(report['input_validation']['alpha_zero_exact_gate']['variant_a_top20_equivalence'], sort_keys=True)}`",
        f"Historical saved-artifact comparison: `{json.dumps(report['input_validation']['variant_a_reference']['historical_saved_recommendation_comparison'], sort_keys=True)}`",
        "The saved recommendation artifact has no verified execution manifest. The six historical substitution rows across three users remain a provenance limitation; historical saved metrics are not treated as paired results.",
        "",
        "## Runtime, inputs, and reproduction",
        "",
        f"Runtime: `{json.dumps(report['runtime_environment'], sort_keys=True)}`",
        f"Stage runtimes (seconds): `{json.dumps(report['runtime_seconds'], sort_keys=True)}`",
        "Inputs (resolved paths):",
        "",
    ])
    lines.extend(f"- `{key}`: `{value}`" for key, value in sorted(report["inputs"].items()))
    lines.extend([
        "",
        "Reproduce from the project root in PowerShell using the dedicated environment, with the output directory absent:",
        "",
        "```powershell",
        "$env:SPARK_LOCAL_IP='127.0.0.1'",
        ".venv_graphframes\\Scripts\\python.exe src/run_stage_a_metadata_context_recommender_v3.py --config config/stage_a_metadata_context_v3.json",
        "```",
        "",
        "Execution is local[2]; this experiment does not measure cluster scalability. Fronkon controversy is excluded, and behavioral LPA remains secondary.",
        "",
    ])
    output_path.write_text("\n".join(lines), encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="config/stage_a_metadata_context_v3.json")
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
    spark_temp_path = configure_spark_windows_runtime(output_dir)
    run_started = time.perf_counter()
    timings: dict[str, float] = {}
    report: dict[str, Any] = {
        "status": "RUNNING", "created_utc": datetime.now(timezone.utc).isoformat(),
        "config_path": str(config_path), "output_dir": str(output_dir),
        "inputs": {key: str(value) for key, value in paths.items()},
        "source_hashes": {"versioned_runner_sha256": sha256_file(Path(__file__).resolve()),
                          "configuration_sha256": sha256_file(config_path),
                          "diagnostic_v4_report_sha256": sha256_file(paths["diagnostic_v4_report"]),
                          "variant_a_v8_report_sha256": sha256_file(paths["variant_a_v8_report"]),
                          "behavioral_graph_build_report_sha256": sha256_file(paths["behavioral_graph_build_report"])},
        "input_file_manifest": {
            key: input_manifest(paths[key]) for key in (
                "l1_parquet", "l2_parquet", "shared_audience_edges",
                "saved_baseline_recommendations", "validation_game", "validation_time",
                "test_game", "test_time", "diagnostic_variant_a_top20",
                "diagnostic_variant_a_mismatch_user_scores", "diagnostic_v4_report",
                "variant_a_v8_scores", "variant_a_v8_top20", "variant_a_v8_report",
                "behavioral_graph_build_report")
        } | {"directed_graph_edges": input_manifest(paths["directed_graph_root"] / "edges_parquet")},
    }

    os.environ["SPARK_LOCAL_IP"] = config["runtime"]["local_ip"]
    spark = (SparkSession.builder.appName("StageA_MetadataContextRecommenderV3")
             .master(config["runtime"]["master"])
             .config("spark.driver.memory", config["runtime"]["driver_memory"])
             .config("spark.driver.host", config["runtime"]["driver_host"])
             .config("spark.driver.bindAddress", config["runtime"]["driver_bind_address"])
             .config("spark.sql.shuffle.partitions", str(config["runtime"]["shuffle_partitions"]))
             .config("spark.sql.adaptive.enabled", str(config["runtime"]["adaptive_enabled"]).lower()).getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    report["runtime_environment"] = {"python": sys.version.split()[0], "spark": spark.version, "java_home": os.environ.get("JAVA_HOME"), "spark_home": os.environ.get("SPARK_HOME"), "spark_temp_path": spark_temp_path, "os": platform.platform(), **config["runtime"], "adaptive_enabled": spark.conf.get("spark.sql.adaptive.enabled")}
    try:
        if spark.version != config["runtime"]["spark_version_expected"]:
            raise ValueError(f"Expected Spark {config['runtime']['spark_version_expected']}, got {spark.version}")
        t = time.perf_counter()
        l1 = spark.read.parquet(str(paths["l1_parquet"]))
        l2 = spark.read.parquet(str(paths["l2_parquet"]))
        graph_edges = spark.read.parquet(str(paths["directed_graph_root"] / "edges_parquet"))
        baseline_edges = spark.read.parquet(str(paths["shared_audience_edges"]))
        saved_recs = paths["saved_baseline_recommendations"]
        variant_a_v8_scores_raw = spark.read.parquet(str(paths["variant_a_v8_scores"]))
        variant_a_v8_top20_raw = spark.read.parquet(str(paths["variant_a_v8_top20"]))
        variant_a_v8_report = json.loads(paths["variant_a_v8_report"].read_text(encoding="utf-8"))
        graph_build_report = json.loads(paths["behavioral_graph_build_report"].read_text(encoding="utf-8"))
        diagnostic_v4_report = json.loads(paths["diagnostic_v4_report"].read_text(encoding="utf-8"))
        report["input_schemas"] = {
            "l1": l1.schema.simpleString(), "l2": l2.schema.simpleString(),
            "shared_audience_edges": baseline_edges.schema.simpleString(),
            "directed_graph_edges": graph_edges.schema.simpleString(),
            "v8_variant_a_eligible_scores": variant_a_v8_scores_raw.schema.simpleString(),
            "v8_variant_a_top20": variant_a_v8_top20_raw.schema.simpleString(),
        }
        assert_columns(l1, ["user_id", "app_id"], "L1 Parquet")
        assert_columns(l2, ["app_id", "genres", "publishers"], "L2 Parquet")
        assert_columns(graph_edges, ["src_app_id", "dst_app_id", "weight", "source_rank"], "directed graph edges")
        assert_columns(baseline_edges, ["source_app_id", "candidate_app_id", "co_purchase_score", "neighbor_rank"], "saved baseline edges")
        assert_columns(variant_a_v8_scores_raw, ["user_id", "candidate_app_id", "recommendation_score"], "v8 eligible Variant A scores")
        assert_columns(variant_a_v8_top20_raw, ["user_id", "rank", "candidate_app_id", "score"], "v8 Variant A Top-20")
        if l1.schema["app_id"].dataType.simpleString() != "int" or baseline_edges.schema["source_app_id"].dataType.simpleString() != "int" or baseline_edges.schema["candidate_app_id"].dataType.simpleString() != "int":
            raise ValueError("Variant A requires integer AppIDs in L1 and saved edges; stopping without casts")
        if variant_a_v8_report.get("status") != "COMPLETED" or variant_a_v8_report.get("runtime", {}).get("spark_version") != "4.2.0":
            raise ValueError("Configured v8 baseline reference is not a completed Spark 4.2.0 equivalence run")
        if graph_build_report.get("status") != "BUILT" or graph_build_report.get("add_reverse_edges") is not False:
            raise ValueError("Behavioral graph build provenance or directed-edge setting is not verified")
        if str(graph_build_report.get("source", "")).casefold() != str(paths["shared_audience_edges"]).casefold():
            raise ValueError("Behavioral graph was not built from the configured shared-audience baseline edges")
        edge_check = check_edge_equivalence(baseline_edges, graph_edges)
        genre_quality = inspect_string_array(l2, "app_id", "genres")
        publisher_quality = inspect_string_array(l2, "app_id", "publishers")

        validation_pairs, validation_users, validation_split = read_split(spark, paths["validation_game"], paths["validation_time"], "validation")
        test_pairs_raw, test_users, test_split = read_split(spark, paths["test_game"], paths["test_time"], "test")
        expected_users = int(config["expected_users_per_split"])
        expected_rows = int(config["expected_interactions_per_split"])
        for split_report in (validation_split, test_split):
            if split_report["distinct_users"] != expected_users or split_report["interaction_rows"] != expected_rows:
                raise ValueError(f"Unexpected {split_report['split']} split cardinality: {split_report}")

        history_pairs = l1.select(F.col("user_id").cast("string").alias("user_id"), F.col("app_id").alias("app_id")).dropDuplicates(["user_id", "app_id"]).cache()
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

        # Match Variant A's order: restrict L1 histories to held-out users first,
        # then deduplicate user-game pairs. Keep each split separate.
        validation_history = (l1.select("user_id", "app_id").join(validation_users, "user_id", "inner")
                              .dropDuplicates(["user_id", "app_id"]).cache())
        test_history = (l1.select("user_id", "app_id").join(test_users, "user_id", "inner")
                        .dropDuplicates(["user_id", "app_id"]).cache())
        expected_test_history_rows = int(variant_a_v8_report["counts"]["history_pairs_after_user_join_dedup"])
        if test_history.count() != expected_test_history_rows:
            raise ValueError("Test L1 history differs from the passed v8 Variant A reference")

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
        report["input_validation"] = {"edge_equivalence": edge_check, "genre_quality": genre_quality, "publisher_quality": publisher_quality, "split_integrity": split_report}
        write_json(report, output_dir / "validation_report.json")
        timings["input_edge_split_preflight_seconds"] = round(time.perf_counter() - t, 3)
        LOG.info("Preflight passed: edge equivalence, publisher checks, keyed split integrity.")

        # Reuse v8's complete, exact-equivalence-gated outputs as the baseline.
        # This avoids rebuilding or trusting the unmanifested saved artifact.
        variant_a_test_candidates = variant_a_v8_scores_raw.select(
            "user_id", "candidate_app_id", F.col("recommendation_score").alias("baseline_score"))
        variant_a_top20 = variant_a_v8_top20_raw.select("user_id", "rank", "candidate_app_id", "score")
        if variant_a_top20.count() != 1_000_000 or variant_a_test_candidates.count() != 9_836_175:
            raise ValueError("v8 Variant A reference artifacts have unexpected row counts")
        historical_difference = historical_saved_difference(
            variant_a_top20, saved_recs, output_dir / "historical_saved_vs_variant_a_mismatches_parquet")
        report["input_validation"]["variant_a_reference"] = {
            "source": str(paths["variant_a_v8_report"]),
            "v8_status": variant_a_v8_report["status"],
            "eligible_score_rows": variant_a_test_candidates.count(),
            "top20_rows": variant_a_top20.count(),
            "historical_saved_recommendation_comparison": historical_difference,
            "historical_saved_provenance_limitation": diagnostic_v4_report["provenance_limitation"],
        }

        # Publisher strings were checked above. Build typed, normalized features
        # and calculate Jw only for the 125,062 directed candidate edges.
        t = time.perf_counter()
        edge_context, context_report = build_context_edges(l2, graph_edges.select(
            F.col("src_app_id").cast("int").alias("src_app_id"), F.col("dst_app_id").cast("int").alias("dst_app_id"),
            F.col("weight").cast("double").alias("weight"), F.col("source_rank").cast("int").alias("source_rank")),
            {"l2_app_id": "app_id", "l2_genres": "genres", "l2_publishers": "publishers"})
        edge_context.write.mode("errorifexists").parquet(str(output_dir / "directed_edge_metadata_jaccard_parquet"))
        timings["metadata_context_edge_scoring_seconds"] = round(time.perf_counter() - t, 3)
        report["metadata_context"] = context_report
        report["metadata_context"].update({
            "features_used": ["typed genre:<normalized-value>", "typed publisher:<normalized-value>"],
            "features_excluded": ["developer", "category", "controversy", "behavioral LPA"],
            "idf_formula": "1 + ln((N + 1) / (df + 1)); N is the 2,238 L2 metadata game count",
            "weighted_jaccard": "sum(IDF over typed-feature intersection) / sum(IDF over typed-feature union)",
            "missing_metadata_similarity": 0.0,
            "candidate_scope": "only the configured existing 125,062 directed behavioral edges; no all-pairs similarity graph",
            "heldout_label_leakage_check": "graph build report source is the saved shared-audience edge table; metadata comes from L2; validation/test labels are used only after feature and score construction",
        })

        all_eval_users = validation_users.unionByName(test_users).distinct().cache()
        histories = validation_history.unionByName(test_history).dropDuplicates(["user_id", "app_id"]).cache()
        history_count = histories.count()
        feature_apps = l2.select(F.col("app_id").cast("int").alias("app_id")).distinct()
        history_with_metadata = histories.join(feature_apps, "app_id", "left_semi").count()
        report["user_history_metadata_coverage"] = {
            "heldout_user_union": all_eval_users.count(),
            "l1_history_interactions": history_count,
            "history_interactions_with_l2_game_metadata": history_with_metadata,
            "history_interaction_metadata_coverage": history_with_metadata / history_count if history_count else 0.0,
            "distinct_history_game_ids_without_l2_metadata": histories.select("app_id").distinct().join(feature_apps, "app_id", "left_anti").count(),
        }

        # Compute validation B and C separately. For test, reuse the full v8 B
        # table so alpha=0 can be compared against every eligible baseline pair.
        t = time.perf_counter()
        scoring_edges = baseline_edges.select(
            F.col("source_app_id").alias("src_app_id"),
            F.col("candidate_app_id").alias("dst_app_id"),
            F.col("co_purchase_score").alias("weight"),
            F.col("neighbor_rank").alias("source_rank"),
        )
        validation_baseline = score_variant_a_baseline(validation_history, scoring_edges).persist(StorageLevel.MEMORY_AND_DISK)
        validation_context = score_context_contribution(validation_history, edge_context).persist(StorageLevel.MEMORY_AND_DISK)
        validation_key_check = exact_candidate_key_equivalence(validation_baseline, validation_context, "validation B and C candidate keys")
        validation_components = combine_score_components(validation_baseline, validation_context).persist(StorageLevel.MEMORY_AND_DISK)
        test_context = score_context_contribution(test_history, edge_context).persist(StorageLevel.MEMORY_AND_DISK)
        test_seen = test_history.select("user_id", F.col("app_id").alias("candidate_app_id")).distinct()
        test_context_eligible = test_context.join(test_seen, ["user_id", "candidate_app_id"], "left_anti")
        test_context_key_check = exact_candidate_key_equivalence(variant_a_test_candidates, test_context_eligible, "seen-filtered test B and C candidate keys")
        test_components = combine_score_components(variant_a_test_candidates, test_context).persist(StorageLevel.MEMORY_AND_DISK)
        for name, frame in (("validation", validation_components), ("test", test_components)):
            if frame.filter(F.col("baseline_score").isNull() | F.col("context_contribution").isNull() | F.isnan("baseline_score") | F.isnan("context_contribution")).limit(1).count():
                raise ValueError(f"Null/NaN {name} baseline or context score found")
        validation_components.write.mode("errorifexists").parquet(str(output_dir / "validation_score_components_parquet"))
        test_components.write.mode("errorifexists").parquet(str(output_dir / "test_score_components_parquet"))
        timings["separate_baseline_and_context_aggregation_seconds"] = round(time.perf_counter() - t, 3)

        # Apply the exact Variant A seen-item filter to the validation cohort;
        # test candidates were already seen-filtered in the v8 baseline table.
        validation_seen = validation_history.select("user_id", F.col("app_id").alias("candidate_app_id")).distinct()
        validation_candidates = validation_components.join(validation_seen, ["user_id", "candidate_app_id"], "left_anti").persist(StorageLevel.MEMORY_AND_DISK)
        test_candidates = test_components.persist(StorageLevel.MEMORY_AND_DISK)
        eligible_components = (validation_candidates.select("user_id", "candidate_app_id")
                               .unionByName(test_candidates.select("user_id", "candidate_app_id"))
                               .dropDuplicates(["user_id", "candidate_app_id"]).persist(StorageLevel.MEMORY_AND_DISK))

        # Stop before any validation/test relevance labels if alpha=0 differs.
        alpha0_score_check = exact_score_equivalence(variant_a_test_candidates, test_components, "all seen-filtered test candidate scores: v8 Variant A B vs S_0")
        alpha0_ranked = rank_candidates(test_candidates, "enhanced_score", 20).persist(StorageLevel.MEMORY_AND_DISK)
        alpha0_ranked.count()
        alpha0_top20_check = exact_ranked_equivalence(variant_a_top20, alpha0_ranked, "test Top-20: v8 Variant A vs S_0")
        report["input_validation"]["alpha_zero_exact_gate"] = {
            "test_candidate_pair_check": test_context_key_check,
            "validation_B_C_candidate_pair_check": validation_key_check,
            "test_score_equivalence": alpha0_score_check,
            "variant_a_top20_equivalence": alpha0_top20_check,
        }
        write_json(report, output_dir / "validation_report.json")
        LOG.info("Alpha-zero full candidate-score and Top-20 equivalence passed; validation tuning may begin.")

        # Coverage aggregates are computed separately from B and C.
        context_coverage_rows = (
            histories.alias("h").join(edge_context.alias("e"), F.col("h.app_id") == F.col("e.src_app_id"), "inner")
            .groupBy(F.col("h.user_id").alias("user_id"), F.col("e.dst_app_id").alias("candidate_app_id"))
            .agg(
                F.sum((F.col("e.has_source_metadata") & F.col("e.has_destination_metadata")).cast("long")).alias("metadata_covered_history_edges"),
                F.sum((F.col("e.metadata_jaccard") > 0).cast("long")).alias("positive_similarity_history_edges"),
            )
        )
        context_coverage_rows.write.mode("errorifexists").parquet(str(output_dir / "user_candidate_context_coverage_parquet"))
        timings["common_candidate_generation_seconds"] = round(time.perf_counter() - t, 3)

        if test_candidates.count() != variant_a_test_candidates.count():
            raise ValueError("Test score components changed the v8 seen-filtered candidate count")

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
            if ndcg20 > best_ndcg or (ndcg20 == best_ndcg and (selected_alpha is None or alpha < selected_alpha)):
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

        base_cov, test_per_user_coverage = coverage_report(test_candidates, test_users, test_pairs)
        valid_cov, validation_per_user_coverage = coverage_report(validation_candidates, validation_users, validation_pairs)
        test_per_user_coverage.write.mode("errorifexists").parquet(str(output_dir / "test_per_user_candidate_coverage_parquet"))
        validation_per_user_coverage.write.mode("errorifexists").parquet(str(output_dir / "validation_per_user_candidate_coverage_parquet"))
        eligible_context_coverage = context_coverage_rows.join(eligible_components.select("user_id", "candidate_app_id"), ["user_id", "candidate_app_id"], "left_semi")
        context_candidate_rows = eligible_context_coverage.agg(
            F.sum((F.col("metadata_covered_history_edges") > 0).cast("long")).alias("metadata_supported_candidate_pairs"),
            F.sum((F.col("positive_similarity_history_edges") > 0).cast("long")).alias("positive_similarity_candidate_pairs"),
            F.count("*").alias("all_user_candidate_pairs"),
        ).first().asDict()
        def metadata_coverage_for(candidates: DataFrame) -> dict[str, Any]:
            selected = context_coverage_rows.join(
                candidates.select("user_id", "candidate_app_id"), ["user_id", "candidate_app_id"], "left_semi")
            row = selected.agg(
                F.sum((F.col("metadata_covered_history_edges") > 0).cast("long")).alias("metadata_supported_pairs"),
                F.sum((F.col("positive_similarity_history_edges") > 0).cast("long")).alias("positive_similarity_pairs"),
                F.count("*").alias("candidate_pairs"),
            ).first().asDict()
            pairs = int(row["candidate_pairs"] or 0)
            supported = int(row["metadata_supported_pairs"] or 0)
            similar = int(row["positive_similarity_pairs"] or 0)
            return {"candidate_pairs": pairs, "metadata_supported_pairs": supported,
                    "metadata_supported_fraction": supported / pairs if pairs else 0.0,
                    "positive_similarity_pairs": similar,
                    "positive_similarity_fraction": similar / pairs if pairs else 0.0,
                    "missing_metadata_similarity_value": 0.0}
        test_metadata_coverage = metadata_coverage_for(test_candidates)
        validation_metadata_coverage = metadata_coverage_for(validation_candidates)
        final_prediction_check = exact_ranked_equivalence(variant_a_top20, baseline_ranked, "test baseline metrics ranking vs Variant A reference")
        report["recommendation_results"] = {
            "method": "IDF-weighted metadata-context enhancement of the shared-audience score",
            "formula": "B(u,j)=sum_i w_ij; C(u,j)=sum_i(w_ij*Jw(i,j)); S_alpha(u,j)=B(u,j)+alpha*C(u,j)",
            "aggregation_separation": "B and C are grouped independently; no context or coverage aggregate is included in B's Variant A aggregation.",
            "selected_alpha": selected_alpha,
            "same_directed_candidate_universe": True,
            "test_users": test_users.count(),
            "validation_users": validation_users.count(),
            "test_candidate_pairs_after_seen_filter": test_candidates.count(),
            "validation_candidate_pairs_after_seen_filter": validation_candidates.count(),
            "test_relevance_pairs": test_pairs.count(),
            "validation_relevance_pairs": validation_pairs.count(),
            "test_evaluated_after_validation_alpha_frozen": True,
            "validation_selection_metric": "mean NDCG@20 only",
            "test_baseline_metrics": baseline_test_metrics,
            "test_enhanced_metrics": enhanced_test_metrics,
            "baseline_metrics_recalculated_from_variant_a_equivalent_predictions": True,
            "historical_saved_baseline_metrics_not_paired": config["metrics"]["historical_saved_baseline_metrics_not_paired"],
            "historical_metric_comparison_note": "Historical metrics are retained as context only; missing execution provenance and six saved-vs-Variant-A rank substitutions mean they are not treated as paired results.",
            "test_metric_difference_enhanced_minus_baseline": {
                str(k): {metric: enhanced_test_metrics[str(k)][metric] - baseline_test_metrics[str(k)][metric] for metric in ("precision", "recall", "ndcg")}
                for k in config["k_values"]
            },
            "test_metric_direction": {
                str(k): {metric: ("improves" if enhanced_test_metrics[str(k)][metric] > baseline_test_metrics[str(k)][metric]
                                 else "worsens" if enhanced_test_metrics[str(k)][metric] < baseline_test_metrics[str(k)][metric]
                                 else "unchanged")
                         for metric in ("precision", "recall", "ndcg")}
                for k in config["k_values"]
            },
            "baseline_prediction_equivalence": final_prediction_check,
            "alpha_zero_equivalence_gate": report["input_validation"]["alpha_zero_exact_gate"],
            "historical_saved_recommendation_comparison": historical_difference,
            "test_candidate_coverage": base_cov,
            "validation_candidate_coverage": valid_cov,
            "user_candidate_metadata_coverage": {
                "metadata_supported_user_candidate_pairs": int(context_candidate_rows["metadata_supported_candidate_pairs"] or 0),
                "positive_similarity_user_candidate_pairs": int(context_candidate_rows["positive_similarity_candidate_pairs"] or 0),
                "all_user_candidate_pairs": int(context_candidate_rows["all_user_candidate_pairs"] or 0),
                "metadata_supported_fraction": (context_candidate_rows["metadata_supported_candidate_pairs"] or 0) / context_candidate_rows["all_user_candidate_pairs"],
                "positive_similarity_fraction": (context_candidate_rows["positive_similarity_candidate_pairs"] or 0) / context_candidate_rows["all_user_candidate_pairs"],
            },
            "test_candidate_metadata_coverage": test_metadata_coverage,
            "validation_candidate_metadata_coverage": validation_metadata_coverage,
            "interpretation_limit": "Results describe this offline split and local[2] execution only; they do not establish generalization or cluster scalability.",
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
        report["reproduction_command"] = "$env:SPARK_LOCAL_IP='127.0.0.1'; .venv_graphframes\\Scripts\\python.exe src/run_stage_a_metadata_context_recommender_v3.py --config config/stage_a_metadata_context_v3.json"
        write_experiment_report(report, output_dir / "experiment_report.md")
        write_json(report, output_dir / "run_report.json")
        write_json(report, output_dir / "validation_report.json")
        LOG.info("Stage A v3 completed. Selected alpha=%.1f from validation NDCG@20; test enhanced NDCG@20=%.8f, Recall@20=%.8f", selected_alpha, enhanced_test_metrics["20"]["ndcg"], enhanced_test_metrics["20"]["recall"])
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
