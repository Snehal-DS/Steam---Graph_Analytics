"""Controlled probabilistic reranker using the verified Stage A artifacts.

The runner is intentionally separate from Stage A v3 and Variant A v8. It
expects the existing graph to have been built from the documented Spark hash
sample, then trains only on a deterministic, disjoint L1 user cohort.
"""

from __future__ import annotations

import argparse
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
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType

LOGGER = logging.getLogger("student_b_probabilistic")
EPSILON = 1e-12


def load_config(config_path: Path) -> dict[str, Any]:
    """Load JSON configuration and reject incomplete experiment settings."""
    config = json.loads(config_path.read_text(encoding="utf-8"))
    required_sections = ("paths", "graph_membership", "negative_sampling", "model", "evaluation", "runtime")
    missing = [section for section in required_sections if section not in config]
    if missing:
        raise ValueError(f"Configuration is missing sections: {missing}")
    return config


def resolve_path(project_root: Path, raw_path: str) -> Path:
    """Resolve configured paths against the repository root."""
    path = Path(raw_path)
    return path if path.is_absolute() else project_root / path


def write_json(payload: dict[str, Any], path: Path) -> None:
    """Write a JSON report, creating only the new run output directory."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False, default=str), encoding="utf-8")


def sha256_path(path: Path) -> str:
    """Hash one source/config file for run provenance."""
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def assert_columns(frame: DataFrame, required: list[str], name: str) -> None:
    missing = [column for column in required if column not in frame.columns]
    if missing:
        raise ValueError(f"{name} lacks required columns {missing}; found {frame.columns}")


def validate_input_schemas(frames: dict[str, DataFrame]) -> dict[str, str]:
    """Validate the actual existing artifact contracts before transformation."""
    required = {
        "l1": ["user_id", "app_id", "play_time"],
        "baseline_edges": ["source_app_id", "candidate_app_id", "co_purchase_score", "neighbor_rank"],
        "graph_edges": ["src_app_id", "dst_app_id", "weight", "source_rank"],
        "context_edges": ["src_app_id", "dst_app_id", "weight", "metadata_jaccard"],
        "v8_scores": ["user_id", "candidate_app_id", "recommendation_score"],
        "v8_top20": ["user_id", "rank", "candidate_app_id", "score"],
    }
    schema_report: dict[str, str] = {}
    for name, frame in frames.items():
        if name in required:
            assert_columns(frame, required[name], name)
        schema_report[name] = frame.schema.simpleString()
    if frames["l1"].schema["user_id"].dataType != StringType():
        raise TypeError("L1 user_id must be string to reproduce the baseline membership predicate")
    if frames["l1"].schema["app_id"].dataType != IntegerType():
        raise TypeError("L1 app_id must be integer to match saved edge and v8 artifact contracts")
    for column in ("source_app_id", "candidate_app_id", "neighbor_rank"):
        if frames["baseline_edges"].schema[column].dataType not in (IntegerType(), LongType()):
            raise TypeError(f"baseline edge column {column} must be integer typed")
    for column in ("co_purchase_score",):
        if frames["baseline_edges"].schema[column].dataType != DoubleType():
            raise TypeError(f"baseline edge column {column} must be double typed")
    if frames["context_edges"].schema["metadata_jaccard"].dataType != DoubleType():
        raise TypeError("metadata_context_edges.metadata_jaccard must be double typed")
    return schema_report


def membership_expression(user_col: str = "user_id"):
    """Reproduce the baseline's exact built-in-seed xxhash64 predicate."""
    return F.pmod(F.xxhash64(F.col(user_col)), F.lit(39))


def preflight_graph_lineage(
    spark: SparkSession,
    l1: DataFrame,
    graph_edges: DataFrame,
    baseline_edges: DataFrame,
    graph_report_path: Path,
    graph_config: dict[str, Any],
) -> dict[str, Any]:
    """Require source lineage and prove selected training users are disjoint.

    The saved graph contains no contributing-user IDs, so the original 100,302
    members cannot be directly audited from the graph. This gate therefore
    requires matching source/report/config evidence and checks the expected
    sample size from current L1 membership; it fails closed on any discrepancy.
    """
    if not graph_report_path.is_file():
        raise FileNotFoundError(f"Graph provenance report is missing: {graph_report_path}")
    report = json.loads(graph_report_path.read_text(encoding="utf-8"))
    if report.get("status") != "BUILT":
        raise ValueError("Behavioral graph build report is not BUILT")
    source = str(report.get("source", "")).replace("/", "\\").casefold()
    expected_edge_path = str(resolve_path(graph_config["_project_root"], graph_config["paths"]["shared_audience_edges"])).replace("/", "\\").casefold()
    if source != expected_edge_path:
        raise ValueError("Graph build report source does not match the configured shared-audience edge artifact")
    if report.get("add_reverse_edges") is not False or report.get("reverse_edges_added") is True:
        raise ValueError("The configured v8 graph is not verified as the original directed graph")

    members = l1.select("user_id").distinct().withColumn("graph_remainder", membership_expression())
    graph_users = members.filter(F.col("graph_remainder") == F.lit(0)).select("user_id")
    graph_user_count = graph_users.count()
    documented_count = int(graph_config["graph_membership"].get("expected_graph_builder_users", 100302))
    if graph_user_count != documented_count:
        raise ValueError(
            f"Graph membership preflight failed: current hash predicate selects {graph_user_count} users; "
            f"documented graph sample has {documented_count}. Saved edges lack contributor IDs, so membership is unverified."
        )

    graph_input = baseline_edges.select(
        F.col("source_app_id").cast("long").alias("src_app_id"),
        F.col("candidate_app_id").cast("long").alias("dst_app_id"),
        F.col("co_purchase_score").cast("double").alias("weight"),
        F.col("neighbor_rank").cast("int").alias("source_rank"),
    )
    graph_normalized = graph_edges.select(
        F.col("src_app_id").cast("long").alias("src_app_id"),
        F.col("dst_app_id").cast("long").alias("dst_app_id"),
        F.col("weight").cast("double").alias("weight"),
        F.col("source_rank").cast("int").alias("source_rank"),
    )
    left_only = graph_input.select("src_app_id", "dst_app_id").join(
        graph_normalized.select("src_app_id", "dst_app_id"), ["src_app_id", "dst_app_id"], "left_anti"
    ).count()
    right_only = graph_normalized.select("src_app_id", "dst_app_id").join(
        graph_input.select("src_app_id", "dst_app_id"), ["src_app_id", "dst_app_id"], "left_anti"
    ).count()
    weight_mismatches = graph_input.alias("a").join(
        graph_normalized.alias("b"), ["src_app_id", "dst_app_id"], "inner"
    ).filter(
        (F.col("a.weight") != F.col("b.weight")) | (F.col("a.source_rank") != F.col("b.source_rank"))
    ).count()
    if left_only or right_only or weight_mismatches:
        raise ValueError("Saved shared-audience edges and configured directed graph differ")
    return {
        "membership_expression": "pmod(xxhash64(user_id),39)==0 using Spark built-in default hash seed",
        "explicit_hash_seed": None,
        "current_l1_graph_builder_users": graph_user_count,
        "documented_graph_builder_users": documented_count,
        "graph_contributing_user_ids_saved": False,
        "membership_claim": "Predicate and count match; exact historical member identity is not independently proven because no member manifest exists.",
        "edge_key_differences": {"shared_only": left_only, "graph_only": right_only},
        "edge_weight_or_rank_mismatches": weight_mismatches,
        "edge_equivalence_passed": not (left_only or right_only or weight_mismatches),
    }


def select_training_users(l1: DataFrame, config: dict[str, Any]) -> tuple[DataFrame, dict[str, Any]]:
    """Select a hash-ordered pilot cohort outside graph-builder membership."""
    membership = membership_expression()
    pool = (
        l1.select("user_id").distinct()
        .withColumn("graph_remainder", membership)
        .filter(F.col("graph_remainder") != F.lit(0))
    )
    requested = int(config["graph_membership"]["pilot_training_users"])
    pool_size = pool.count()
    if pool_size < requested:
        raise ValueError(f"Disjoint model-training pool has {pool_size} users; {requested} required")

    # SHA-256 ordering is independent of Spark partition/order nondeterminism;
    # user_id is the explicit deterministic collision tie-break.
    selected = (
        pool.withColumn("cohort_order_hash", F.sha2(F.col("user_id"), 256))
        .orderBy(F.asc("cohort_order_hash"), F.asc("user_id"))
        .limit(requested)
        .select("user_id")
        .cache()
    )
    selected_count = selected.count()
    graph_members = l1.select("user_id").distinct().withColumn("graph_remainder", membership).filter(
        F.col("graph_remainder") == 0
    ).select("user_id")
    overlap = selected.join(graph_members, "user_id", "inner").count()
    if selected_count != requested or overlap != 0:
        raise ValueError(f"Model-training cohort integrity failed: selected={selected_count}, overlap={overlap}")
    summary = {
        "pool_users_outside_graph_sample": pool_size,
        "requested_training_users": requested,
        "selected_training_users": selected_count,
        "graph_builder_overlap_users": overlap,
        "ordering_hash": "sha2(user_id,256)",
        "secondary_order": "user_id ascending",
        "graph_membership_predicate": "pmod(xxhash64(user_id),39)==0",
        "selection_is_deterministic": True,
    }
    return selected, summary


def canonical_edges(baseline_edges: DataFrame, context_edges: DataFrame) -> DataFrame:
    """Join B and C to the same directed top-50 edge keys."""
    baseline = baseline_edges.select(
        F.col("source_app_id").cast("int").alias("src_app_id"),
        F.col("candidate_app_id").cast("int").alias("dst_app_id"),
        F.col("co_purchase_score").cast("double").alias("weight"),
        F.col("neighbor_rank").cast("int").alias("source_rank"),
    )
    context = context_edges.select(
        F.col("src_app_id").cast("int").alias("src_app_id"),
        F.col("dst_app_id").cast("int").alias("dst_app_id"),
        F.col("metadata_jaccard").cast("double").alias("metadata_jaccard"),
    )
    context_duplicates = context.groupBy("src_app_id", "dst_app_id").count().filter(F.col("count") != 1).limit(1).count()
    if context_duplicates:
        raise ValueError("Metadata context edge table has duplicate directed keys")
    return baseline.join(context, ["src_app_id", "dst_app_id"], "left").fillna({"metadata_jaccard": 0.0})


def build_metadata_ablation_edges(
    l2: DataFrame, baseline_edges: DataFrame, excluded_feature_type: str
) -> DataFrame:
    """Prepare E5/E6 edge similarities while reusing the fixed graph edges.

    IDF and weighted Jaccard are recomputed over only the retained feature
    family. This preserves the Stage A formula while making each ablation's
    feature space explicit. The function is available for later runs and is
    not invoked by the primary E1–E4 pilot.
    """
    if excluded_feature_type not in {"genre", "publisher"}:
        raise ValueError("Ablation must exclude exactly 'genre' or 'publisher'")
    retained_type = "publisher" if excluded_feature_type == "genre" else "genre"
    raw_col = "publishers" if retained_type == "publisher" else "genres"
    app_col = "app_id" if "app_id" in l2.columns else "AppID"
    metadata = l2.select(F.col(app_col).cast("int").alias("app_id"), F.col(raw_col).alias("values"))
    game_count = metadata.select("app_id").distinct().count()
    if game_count != 2238:
        raise ValueError(f"Metadata ablation expected 2,238 L2 games, found {game_count}")
    features = metadata.select("app_id", F.explode_outer("values").alias("raw_value")).withColumn(
        "value", F.lower(F.trim("raw_value"))
    ).filter(F.col("value").isNotNull() & (F.length("value") > 0)).select(
        "app_id", F.concat(F.lit(retained_type + ":"), F.col("value")).alias("feature_id")
    ).dropDuplicates(["app_id", "feature_id"])
    feature_df = features.groupBy("feature_id").agg(F.countDistinct("app_id").alias("df"))
    idf = feature_df.withColumn("idf", F.lit(1.0) + F.log(F.lit(float(game_count + 1)) / (F.col("df") + 1.0)))
    weighted = features.join(idf.select("feature_id", "idf"), "feature_id", "inner")
    sets = weighted.groupBy("app_id").agg(F.collect_list(F.struct("feature_id", "idf")).alias("features"))
    source_sets = sets.select(F.col("app_id").alias("src_app_id"), F.col("features").alias("src_features"))
    target_sets = sets.select(F.col("app_id").alias("dst_app_id"), F.col("features").alias("dst_features"))
    edges = baseline_edges.select(
        F.col("source_app_id").cast("int").alias("src_app_id"),
        F.col("candidate_app_id").cast("int").alias("dst_app_id"),
        F.col("co_purchase_score").cast("double").alias("weight"),
        F.col("neighbor_rank").cast("int").alias("source_rank"),
    ).join(source_sets, "src_app_id", "left").join(target_sets, "dst_app_id", "left")
    intersection = F.array_intersect("src_features", "dst_features")
    union = F.array_union("src_features", "dst_features")
    intersection_weight = F.aggregate(intersection, F.lit(0.0), lambda acc, item: acc + item["idf"])
    union_weight = F.aggregate(union, F.lit(0.0), lambda acc, item: acc + item["idf"])
    return edges.withColumn(
        "metadata_jaccard",
        F.when((F.size("src_features") > 0) & (F.size("dst_features") > 0) & (union_weight > 0), intersection_weight / union_weight).otherwise(0.0),
    ).select("src_app_id", "dst_app_id", "weight", "source_rank", "metadata_jaccard")


def build_candidate_features(history: DataFrame, edges: DataFrame) -> DataFrame:
    """Aggregate B and C over history sources, returning generated candidates."""
    joined = history.alias("h").join(edges.alias("e"), F.col("h.app_id") == F.col("e.src_app_id"), "inner")
    return joined.groupBy(F.col("h.user_id").alias("user_id"), F.col("e.dst_app_id").alias("candidate_app_id")).agg(
        F.sum(F.col("e.weight")).alias("baseline_score"),
        F.sum(F.col("e.weight") * F.col("e.metadata_jaccard")).alias("context_contribution"),
    )


def build_unseen_candidate_features(history: DataFrame, edges: DataFrame) -> DataFrame:
    """Build B/C candidates from L1 history and remove all already-seen games."""
    generated = build_candidate_features(history, edges)
    seen = history.select("user_id", F.col("app_id").alias("candidate_app_id")).distinct()
    return generated.join(seen, ["user_id", "candidate_app_id"], "left_anti")


def load_saved_selected_model(experiment_dir: Path, lower_bound: float) -> tuple[float, dict[str, float]]:
    """Load and strictly validate the saved validation selection and its fit."""
    selection_path = experiment_dir / "validation_alpha_selection.json"
    coefficients_path = experiment_dir / "model_coefficients.json"
    if not selection_path.is_file():
        raise FileNotFoundError(f"Required saved validation selection is missing: {selection_path}")
    if not coefficients_path.is_file():
        raise FileNotFoundError(f"Required saved model coefficients are missing: {coefficients_path}")
    selection = json.loads(selection_path.read_text(encoding="utf-8"))
    coefficient_data = json.loads(coefficients_path.read_text(encoding="utf-8"))
    alpha = float(selection["selected_alpha"])
    models = coefficient_data.get("models_by_alpha", [])
    matches = [row for row in models if math.isclose(float(row.get("alpha", math.nan)), alpha, rel_tol=0.0, abs_tol=1e-12)]
    if len(matches) != 1:
        raise ValueError(f"Expected exactly one saved coefficient row for selected alpha={alpha}; found {len(matches)}")
    model = matches[0]
    required = ("beta_0", "beta_B", "loss", "iterations", "projected_gradient_norm")
    if not model.get("converged") or any(key not in model for key in required):
        raise ValueError(f"Saved selected model at alpha={alpha} is incomplete or not converged")
    if not all(math.isfinite(float(model[key])) for key in required):
        raise ValueError(f"Saved selected model at alpha={alpha} contains non-finite values")
    if float(model["beta_B"]) < lower_bound:
        raise ValueError(f"Saved beta_B={model['beta_B']} violates lower bound {lower_bound}")
    if not math.isfinite(alpha) or alpha < 0:
        raise ValueError(f"Saved selected alpha is invalid: {alpha}")
    return alpha, {key: float(model[key]) for key in ("alpha", "beta_0", "beta_B", "loss", "iterations", "projected_gradient_norm")} | {"converged": True}


def run_test_recovery(config_path: Path) -> None:
    """Evaluate only the saved validation-selected model on the official test split."""
    project_root = Path(__file__).resolve().parents[4]
    config = load_config(config_path)
    paths = {key: resolve_path(project_root, value) for key, value in config["paths"].items()}
    experiment_dir = paths["output_root"] / config["output_name"]
    output_dir = experiment_dir / "test_recovery_v1"
    required_inputs = ("l1_parquet", "shared_audience_edges", "metadata_context_edges", "test_game", "test_time", "v8_report")
    missing = [str(paths[key]) for key in required_inputs if not paths[key].exists()]
    if missing:
        raise FileNotFoundError("Required test-recovery inputs are missing:\n" + "\n".join(missing))
    if output_dir.exists():
        raise FileExistsError(f"Refusing to overwrite recovery output directory: {output_dir}")
    alpha, selected_params = load_saved_selected_model(
        experiment_dir, float(config["model"]["baseline_coefficient_lower_bound"])
    )
    output_dir.mkdir(parents=True)
    file_handler = logging.FileHandler(output_dir / "execution.log", encoding="utf-8")
    file_handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    LOGGER.addHandler(file_handler)
    LOGGER.setLevel(logging.INFO)
    started = time.perf_counter()
    report: dict[str, Any] = {
        "status": "RUNNING", "run_mode": "test_only_recovery",
        "config_path": str(config_path), "source_hash": sha256_path(Path(__file__).resolve()),
        "experiment_dir": str(experiment_dir), "output_dir": str(output_dir),
        "selected_alpha": alpha, "selected_coefficients": selected_params,
        "training_rerun": False, "validation_rerun": False,
        "test_pair_exclusion": config["evaluation"]["known_test_train_overlap"],
        "test_labels_used_for_model_selection_or_fitting": False,
    }
    if os.name == "nt":
        report["runtime_temp_path"] = configure_spark_windows_runtime(output_dir)
    spark = setup_spark(config, config["run_name"] + "_test_recovery")
    try:
        if spark.version != config["runtime"]["spark_version_expected"]:
            raise ValueError(f"Expected Spark {config['runtime']['spark_version_expected']}, found {spark.version}")
        frames = {
            "l1": spark.read.parquet(str(paths["l1_parquet"])),
            "baseline_edges": spark.read.parquet(str(paths["shared_audience_edges"])),
            "context_edges": spark.read.parquet(str(paths["metadata_context_edges"])),
        }
        report["schemas"] = validate_input_schemas(frames)
        edges = canonical_edges(frames["baseline_edges"], frames["context_edges"]).persist(StorageLevel.MEMORY_AND_DISK)
        test_pairs = read_keyed_split(spark, paths["test_game"], paths["test_time"], "test")
        test_users = test_pairs.select("user_id").distinct().cache()
        raw_test_user_count = test_users.count()
        v8_lineage = json.loads(paths["v8_report"].read_text(encoding="utf-8"))
        expected_test_users = int(v8_lineage.get("counts", {}).get("test_users", -1))
        if expected_test_users > 0 and raw_test_user_count != expected_test_users:
            raise ValueError(f"Test split has {raw_test_user_count} users; expected baseline population {expected_test_users}")

        overlap = config["evaluation"]["known_test_train_overlap"]
        overlap_condition = (F.col("user_id") == F.lit(str(overlap["user_id"]))) & (F.col("app_id") == F.lit(int(overlap["app_id"])))
        documented_overlap_count = test_pairs.filter(overlap_condition).count()
        if documented_overlap_count != 1:
            raise ValueError(f"Expected exactly one documented test-pair overlap to exclude; found {documented_overlap_count}")
        test_relevance = test_pairs.filter(~overlap_condition).cache()
        l1 = frames["l1"].select("user_id", "app_id").dropDuplicates(["user_id", "app_id"])
        remaining_l1_test_overlap = l1.join(test_relevance, ["user_id", "app_id"], "inner").count()
        if remaining_l1_test_overlap:
            raise ValueError(f"Found {remaining_l1_test_overlap} L1/test overlaps after documented exclusion")
        test_history = l1.join(test_users, "user_id", "inner")
        test_candidates = build_unseen_candidate_features(test_history, edges).persist(StorageLevel.MEMORY_AND_DISK)
        residual_seen = test_candidates.join(
            test_history.select("user_id", F.col("app_id").alias("candidate_app_id")).distinct(),
            ["user_id", "candidate_app_id"], "inner",
        ).limit(1).count()
        if residual_seen:
            raise ValueError("Test candidate construction retained a seen game")

        final_scored = score_candidates(test_candidates, selected_params).persist(StorageLevel.MEMORY_AND_DISK)
        probability_report = validate_probabilities(final_scored, "test-only recovery")
        test_ranked = rank_candidates(final_scored, "logit", max(config["evaluation"]["k_values"])).persist(StorageLevel.MEMORY_AND_DISK)
        test_metrics, test_per_user = metric_tables(test_ranked, test_relevance, test_users, config["evaluation"]["k_values"])
        test_ranked.write.mode("errorifexists").parquet(str(output_dir / "test_ranked_parquet"))
        test_per_user.write.mode("errorifexists").parquet(str(output_dir / "test_per_user_metrics_parquet"))
        final_scored.write.mode("errorifexists").parquet(str(output_dir / "test_candidate_probabilities_parquet"))
        relevant_count = test_relevance.count()
        candidate_count = test_candidates.count()
        covered_count = test_relevance.join(
            test_candidates.select("user_id", F.col("candidate_app_id").alias("app_id")),
            ["user_id", "app_id"], "left_semi",
        ).count()
        report.update({
            "status": "COMPLETED", "spark_version": spark.version,
            "test_users": raw_test_user_count,
            "test_pairs_before_exclusion": test_pairs.count(),
            "test_relevance_pairs_after_exclusion": relevant_count,
            "documented_overlap_pairs_excluded": documented_overlap_count,
            "remaining_l1_test_overlaps": remaining_l1_test_overlap,
            "candidate_pairs_after_seen_filter": candidate_count,
            "positive_candidate_coverage": covered_count / relevant_count if relevant_count else 0.0,
            "positive_targets_in_candidates": covered_count,
            "test_metrics": test_metrics,
            "probability_diagnostics": probability_report,
            "runtime_seconds": round(time.perf_counter() - started, 3),
            "candidate_construction": "L1 history for the same official test users -> shared-audience directed edges with B and C sums -> left-anti seen-game filter",
        })
        write_json(report, output_dir / "test_recovery_report.json")
        LOGGER.info("Test-only recovery completed for saved alpha %.3f", alpha)
    except Exception as exc:
        report.update({"status": "FAILED", "error": f"{type(exc).__name__}: {exc}", "runtime_seconds": round(time.perf_counter() - started, 3)})
        write_json(report, output_dir / "test_recovery_report.json")
        raise
    finally:
        spark.stop()


def build_training_pairs(
    l1: DataFrame, selected_users: DataFrame, edges: DataFrame, config: dict[str, Any]
) -> tuple[DataFrame, dict[str, Any]]:
    """Create leakage-safe target-excluded positives and deterministic negatives."""
    all_selected_history = (
        l1.select("user_id", "app_id").join(selected_users, "user_id", "inner")
        .dropDuplicates(["user_id", "app_id"]).persist(StorageLevel.MEMORY_AND_DISK)
    )
    all_positive_keys = all_selected_history.select(
        "user_id", F.col("app_id").alias("candidate_app_id")
    ).dropDuplicates()
    user_histories = all_selected_history.groupBy("user_id").agg(F.collect_set("app_id").alias("history_apps"))

    # A positive target is scored from the same graph after removing that
    # target from its own user's history; it cannot generate its own features.
    target_source_history = all_selected_history.alias("h").join(
        all_positive_keys.alias("p"), "user_id", "inner"
    ).filter(F.col("h.app_id") != F.col("p.candidate_app_id")).select(
        F.col("h.user_id").alias("user_id"), F.col("h.app_id").alias("app_id"),
        F.col("p.candidate_app_id").alias("target_app_id"),
    )
    target_candidates = target_source_history.alias("h").join(
        edges.alias("e"), F.col("h.app_id") == F.col("e.src_app_id"), "inner"
    ).filter(F.col("e.dst_app_id") == F.col("h.target_app_id")).groupBy(
        "h.user_id", "h.target_app_id"
    ).agg(
        F.sum("e.weight").alias("baseline_score"),
        F.sum(F.col("e.weight") * F.col("e.metadata_jaccard")).alias("context_contribution"),
    ).select(F.col("user_id"), F.col("target_app_id").alias("candidate_app_id"), "baseline_score", "context_contribution")
    covered_count = target_candidates.count()
    positive_count = all_positive_keys.count()
    uncovered_count = positive_count - covered_count
    coverage = covered_count / positive_count if positive_count else 0.0
    minimum_coverage = float(config["evaluation"]["minimum_training_positive_candidate_coverage"])
    if coverage < minimum_coverage:
        raise ValueError(
            f"Positive-target coverage {coverage:.4f} is below configured minimum {minimum_coverage:.4f}; "
            "uncovered targets will not be converted into zero-feature examples."
        )

    # Standard recommendation candidates use the complete known history and
    # exclude all seen items. Their B/C values provide the negative pool.
    generated = build_candidate_features(all_selected_history.select("user_id", "app_id"), edges)
    negative_pool = generated.join(all_positive_keys, ["user_id", "candidate_app_id"], "left_anti")
    ratio = int(config["negative_sampling"]["negatives_per_positive"])
    seed = int(config["negative_sampling"]["seed"])
    negative_window = Window.partitionBy("user_id").orderBy(
        F.sha2(F.concat_ws("|", F.col("user_id"), F.col("candidate_app_id").cast("string"), F.lit(str(seed))), 256),
        F.asc("candidate_app_id"),
    )
    negatives = (
        negative_pool.withColumn("negative_rank", F.row_number().over(negative_window))
        .join(covered_count_by_user(target_candidates), "user_id", "inner")
        .filter(F.col("negative_rank") <= F.col("covered_positive_count") * F.lit(ratio))
        .select("user_id", "candidate_app_id", "baseline_score", "context_contribution")
        .withColumn("label", F.lit(0.0))
    )
    positives = target_candidates.withColumn("label", F.lit(1.0))
    examples = positives.unionByName(negatives).persist(StorageLevel.MEMORY_AND_DISK)
    invalid_label = F.col("label").isNull() | (~F.col("label").isin(0.0, 1.0))
    invalid_baseline = (
        F.col("baseline_score").isNull() | F.isnan("baseline_score")
        | (F.abs(F.col("baseline_score")) == F.lit(float("inf")))
        | (F.col("baseline_score") < 0)
    )
    invalid_context = (
        F.col("context_contribution").isNull() | F.isnan("context_contribution")
        | (F.abs(F.col("context_contribution")) == F.lit(float("inf")))
        | (F.col("context_contribution") < 0)
    )
    invalid = examples.filter(invalid_label | invalid_baseline | invalid_context).limit(1).count()
    if invalid:
        raise ValueError("Training examples contain invalid labels or feature values")
    positive_examples = examples.filter(F.col("label") == 1.0).count()
    negative_examples = examples.filter(F.col("label") == 0.0).count()
    if not positive_examples or not negative_examples:
        raise ValueError("Training examples must contain at least one positive and one negative label")
    return examples, {
        "positive_targets_total": positive_count,
        "positive_targets_covered": covered_count,
        "positive_targets_uncovered": uncovered_count,
        "positive_target_coverage": coverage,
        "minimum_coverage_threshold": minimum_coverage,
        "positive_training_examples": positive_examples,
        "negative_training_examples": negative_examples,
        "negatives_per_covered_positive_requested": ratio,
        "negative_sampling_seed": seed,
        "negative_interpretation": config["negative_sampling"]["interpretation"],
        "target_removed_from_positive_feature_history": True,
        "all_known_positives_excluded_from_negative_pool": True,
    }


def covered_count_by_user(positive_targets: DataFrame) -> DataFrame:
    """Return per-user covered-positive counts for deterministic negative quotas."""
    return positive_targets.groupBy("user_id").agg(F.count("*").alias("covered_positive_count"))


def build_feature_vector(frame: DataFrame, alpha: float) -> DataFrame:
    """Create the two-feature vector while keeping context coefficient fixed."""
    return frame.withColumn(
        "features",
        F.udf(lambda baseline, context: Vectors.dense([math.log1p(float(baseline)), float(context)]),
              "vector")(F.col("baseline_score"), F.col("context_contribution")),
    )


def fit_fixed_alpha_model(training: DataFrame, alpha: float, config: dict[str, Any]) -> dict[str, float]:
    """Fit beta0/betaB with a Spark-aggregated damped active-set Newton solver.

    Spark ML LogisticRegression offers coefficient bounds, but no fixed
    coefficient/offset for alpha*C. Fitting a free context coefficient and
    hoping it equals alpha would be incorrect. The Newton optimizer evaluates
    the fixed-alpha objective and its exact Hessian using Spark aggregate
    reductions only; no training rows are collected to the driver.
    beta_B is projected onto [configured_positive_lower_bound, +infinity).
    """
    lower = float(config["model"]["baseline_coefficient_lower_bound"])
    regularization = float(config["model"]["regularization"])
    tolerance = float(config["model"]["tolerance"])
    max_backtracks = int(config["model"]["optimizer_backtracking_steps"])
    max_iterations = int(config["model"]["max_iterations"])
    if lower <= 0 or max_iterations <= 0 or max_backtracks <= 0:
        raise ValueError("Optimizer requires a positive beta_B lower bound and iteration/backtracking limits")
    frame = training.select(
        F.log1p(F.col("baseline_score")).alias("x"),
        F.col("context_contribution").alias("c"),
        F.col("label").cast("double").alias("y"),
    ).persist(StorageLevel.MEMORY_AND_DISK)
    count = frame.count()
    if count == 0:
        raise ValueError("Cannot fit logistic parameters on an empty training set")
    prevalence = frame.agg(F.avg("y").alias("p")).first()["p"]
    prevalence = min(max(float(prevalence), 1e-6), 1.0 - 1e-6)
    beta0 = math.log(prevalence / (1.0 - prevalence))
    beta_b = 1.0

    def objective_gradient_hessian(intercept: float, slope: float):
        logit = F.lit(intercept) + F.lit(slope) * F.col("x") + F.lit(float(alpha)) * F.col("c")
        # Stable sigmoid branches are algebraically exact and avoid clipping.
        probability = F.when(
            logit >= 0.0,
            F.lit(1.0) / (F.lit(1.0) + F.exp(-logit)),
        ).otherwise(F.exp(logit) / (F.lit(1.0) + F.exp(logit)))
        residual = probability - F.col("y")
        curvature = probability * (F.lit(1.0) - probability)
        # Stable softplus: max(z,0) + log1p(exp(-abs(z))).
        softplus = F.greatest(logit, F.lit(0.0)) + F.log1p(F.exp(-F.abs(logit)))
        row = frame.select(
            (softplus - F.col("y") * logit).alias("loss"),
            residual.alias("residual"),
            F.col("x").alias("x"),
            curvature.alias("curvature"),
        ).agg(
            F.avg("loss").alias("mean_loss"), F.avg("residual").alias("gradient_intercept"),
            F.avg(F.col("residual") * F.col("x")).alias("gradient_slope"),
            F.avg("curvature").alias("hessian_00"),
            F.avg(F.col("curvature") * F.col("x")).alias("hessian_01"),
            F.avg(F.col("curvature") * F.col("x") * F.col("x")).alias("hessian_11"),
        ).first()
        value = float(row["mean_loss"]) + 0.5 * regularization * slope * slope
        grad_intercept = float(row["gradient_intercept"])
        grad_slope = float(row["gradient_slope"]) + regularization * slope
        h00 = float(row["hessian_00"])
        h01 = float(row["hessian_01"])
        h11 = float(row["hessian_11"]) + regularization
        return value, grad_intercept, grad_slope, h00, h01, h11

    value, grad0, gradb, h00, h01, h11 = objective_gradient_hessian(beta0, beta_b)
    completed_iterations = 0
    converged = False
    projected_norm = math.inf
    for iteration in range(max_iterations):
        projected_norm = projected_gradient_norm(beta0, beta_b, grad0, gradb, lower, 1.0)
        if not math.isfinite(value) or not math.isfinite(projected_norm):
            raise ValueError(f"Non-finite optimizer state for alpha={alpha}")
        if projected_norm <= tolerance:
            completed_iterations = iteration
            converged = True
            break
        # Active-set Newton: when the coefficient is at its lower bound and
        # its gradient points out of the feasible region, freeze that variable.
        active = beta_b <= lower + 1e-12 and gradb > 0.0
        damping = 0.0
        direction = None
        for _ in range(12):
            a = h00 + damping
            d = h11 + damping
            if active:
                if a > 0.0:
                    direction = (-grad0 / a, 0.0)
                    break
            else:
                determinant = a * d - h01 * h01
                if a > 0.0 and d > 0.0 and determinant > 1e-18:
                    direction = ((-d * grad0 + h01 * gradb) / determinant,
                                 (h01 * grad0 - a * gradb) / determinant)
                    break
            damping = 1e-8 if damping == 0.0 else damping * 10.0
        if direction is None:
            raise RuntimeError(f"Unable to regularize Newton Hessian for alpha={alpha} at iteration={iteration}")
        delta0, deltab = direction
        # Project the trial direction at the constraint, then backtrack until
        # the exact stable objective is nonincreasing.
        if beta_b <= lower + 1e-12 and gradb > 0.0:
            deltab = 0.0
        step = 1.0
        accepted = False
        for _ in range(max_backtracks):
            next_beta0 = beta0 + step * delta0
            next_beta_b = max(lower, beta_b + step * deltab)
            next_state = objective_gradient_hessian(next_beta0, next_beta_b)
            next_value = next_state[0]
            if math.isfinite(next_value) and next_value <= value:
                accepted = True
                break
            step *= 0.5
        if not accepted:
            raise RuntimeError(f"Damped Newton line search failed for alpha={alpha} at iteration={iteration}")
        beta0, beta_b = next_beta0, next_beta_b
        value, grad0, gradb, h00, h01, h11 = next_state
        completed_iterations = iteration + 1
        projected_norm = projected_gradient_norm(beta0, beta_b, grad0, gradb, lower, 1.0)
        if projected_norm <= tolerance:
            converged = True
            break
    frame.unpersist()
    if not converged:
        raise RuntimeError(
            f"Damped Newton logistic fit did not converge for alpha={alpha} "
            f"within max_iterations={max_iterations}; final projected-gradient norm={projected_norm:.6g}, "
            f"tolerance={tolerance:.6g}"
        )
    if not (math.isfinite(beta0) and math.isfinite(beta_b) and beta_b >= lower):
        raise RuntimeError(f"Constrained logistic fit returned invalid coefficients for alpha={alpha}")
    return {"alpha": float(alpha), "beta_0": beta0, "beta_B": beta_b, "loss": value,
            "iterations": completed_iterations, "projected_gradient_norm": projected_norm,
            "converged": True}


def projected_gradient_norm(
    beta_0: float, beta_b: float, gradient_0: float, gradient_b: float,
    lower_bound: float, step_size: float,
) -> float:
    """Norm of the projected-gradient mapping for beta_B >= lower_bound."""
    projected_0 = beta_0 - step_size * gradient_0
    projected_b = max(lower_bound, beta_b - step_size * gradient_b)
    mapping_0 = (beta_0 - projected_0) / step_size
    mapping_b = (beta_b - projected_b) / step_size
    return math.hypot(mapping_0, mapping_b)


def stable_sigmoid(value: float) -> float:
    """Numerically stable, unclipped sigmoid for local math checks."""
    if value >= 0.0:
        return 1.0 / (1.0 + math.exp(-value))
    exp_value = math.exp(value)
    return exp_value / (1.0 + exp_value)


def logistic_objective_and_gradient(
    beta_0: float, beta_b: float, alpha: float,
    rows: list[tuple[float, float, float]], regularization: float,
) -> tuple[float, float, float]:
    """Pure-Python reference for the exact objective and gradient.

    Each row is (log1p(B), C, label). Intercept is intentionally not
    regularized; beta_B receives the existing L2 penalty only.
    """
    if not rows:
        raise ValueError("At least one row is required")
    losses, residuals, residual_x = [], [], []
    for x, context, label in rows:
        logit = beta_0 + beta_b * x + alpha * context
        softplus = max(logit, 0.0) + math.log1p(math.exp(-abs(logit)))
        losses.append(softplus - label * logit)
        residual = stable_sigmoid(logit) - label
        residuals.append(residual)
        residual_x.append(residual * x)
    size = float(len(rows))
    objective = sum(losses) / size + 0.5 * regularization * beta_b * beta_b
    gradient_0 = sum(residuals) / size
    gradient_b = sum(residual_x) / size + regularization * beta_b
    return objective, gradient_0, gradient_b


def logistic_objective_gradient_hessian(
    beta_0: float, beta_b: float, alpha: float,
    rows: list[tuple[float, float, float]], regularization: float,
) -> tuple[float, tuple[float, float], tuple[tuple[float, float], tuple[float, float]]]:
    """Pure-Python reference objective, exact gradient and Hessian."""
    objective, g0, gb = logistic_objective_and_gradient(beta_0, beta_b, alpha, rows, regularization)
    n = float(len(rows))
    h00 = h01 = h11 = 0.0
    for x, context, label in rows:
        p = stable_sigmoid(beta_0 + beta_b * x + alpha * context)
        w = p * (1.0 - p) / n
        h00 += w
        h01 += w * x
        h11 += w * x * x
    h11 += regularization
    return objective, (g0, gb), ((h00, h01), (h01, h11))


def fit_local_fixed_alpha(
    rows: list[tuple[float, float, float]], alpha: float, regularization: float,
    lower: float, tolerance: float, max_iterations: int, max_backtracks: int,
) -> dict[str, float]:
    """Small-data Newton reference, also used for local verification."""
    prevalence = min(max(sum(row[2] for row in rows) / len(rows), 1e-6), 1.0 - 1e-6)
    b0, bb = math.log(prevalence / (1.0 - prevalence)), 1.0
    for iteration in range(max_iterations):
        loss, (g0, gb), ((h00, h01), (_, h11)) = logistic_objective_gradient_hessian(
            b0, bb, alpha, rows, regularization
        )
        norm = projected_gradient_norm(b0, bb, g0, gb, lower, 1.0)
        if norm <= tolerance:
            return {"beta_0": b0, "beta_B": bb, "loss": loss,
                    "iterations": iteration, "projected_gradient_norm": norm, "converged": True}
        active = bb <= lower + 1e-12 and gb > 0.0
        damping, direction = 0.0, None
        for _ in range(12):
            a, d = h00 + damping, h11 + damping
            det = a * d - h01 * h01
            if active and a > 0:
                direction = (-g0 / a, 0.0)
                break
            if not active and a > 0 and d > 0 and det > 1e-18:
                direction = ((-d * g0 + h01 * gb) / det, (h01 * g0 - a * gb) / det)
                break
            damping = 1e-8 if damping == 0 else damping * 10
        if direction is None:
            raise RuntimeError("local Newton Hessian could not be regularized")
        d0, db = direction
        if active:
            db = 0.0
        step, accepted = 1.0, False
        for _ in range(max_backtracks):
            nb0, nbb = b0 + step * d0, max(lower, bb + step * db)
            nloss = logistic_objective_gradient_hessian(nb0, nbb, alpha, rows, regularization)[0]
            if math.isfinite(nloss) and nloss <= loss:
                b0, bb, accepted = nb0, nbb, True
                break
            step *= 0.5
        if not accepted:
            raise RuntimeError("local damped Newton line search failed")
    raise RuntimeError(f"local Newton fit did not converge in {max_iterations} iterations")


def candidate_feature_diagnostics(candidates: DataFrame) -> dict[str, Any]:
    """Summarize B and C scales in one aggregate over training candidate pairs."""
    count = F.count(F.lit(1))
    stats = candidates.agg(
        count.alias("candidate_count"),
        F.sum((F.col("baseline_score") == 0.0).cast("long")).alias("baseline_zero_count"),
        F.min("baseline_score").alias("baseline_min"), F.max("baseline_score").alias("baseline_max"),
        F.avg("baseline_score").alias("baseline_mean"), F.stddev_pop("baseline_score").alias("baseline_stddev"),
        F.expr("percentile_approx(baseline_score, array(0.5, 0.9, 0.95, 0.99), 10000)").alias("baseline_percentiles"),
        F.sum((F.col("context_contribution") == 0.0).cast("long")).alias("context_zero_count"),
        F.min("context_contribution").alias("context_min"), F.max("context_contribution").alias("context_max"),
        F.avg("context_contribution").alias("context_mean"), F.stddev_pop("context_contribution").alias("context_stddev"),
        F.expr("percentile_approx(context_contribution, array(0.5, 0.9, 0.95, 0.99), 10000)").alias("context_percentiles"),
    ).first().asDict()
    total = int(stats["candidate_count"] or 0)
    def feature(prefix: str) -> dict[str, Any]:
        percentiles = stats[f"{prefix}_percentiles"] or [None] * 4
        return {
            "candidate_count": total,
            "zero_value_percentage": (int(stats[f"{prefix}_zero_count"] or 0) / total * 100.0) if total else 0.0,
            "minimum": stats[f"{prefix}_min"], "maximum": stats[f"{prefix}_max"],
            "mean": stats[f"{prefix}_mean"], "standard_deviation": stats[f"{prefix}_stddev"],
            "median": percentiles[0], "p90": percentiles[1], "p95": percentiles[2], "p99": percentiles[3],
        }
    return {"baseline_B": feature("baseline"), "context_C": feature("context"),
            "population": "training candidate pairs used for fitting (sampled 1:4 positive/negative design)"}


def sigmoid_expr(logit_column):
    """Numerically stable Spark expression for probabilities."""
    clipped = F.greatest(F.lit(-35.0), F.least(F.lit(35.0), logit_column))
    return F.lit(1.0) / (F.lit(1.0) + F.exp(-clipped))


def score_candidates(candidates: DataFrame, coefficients: dict[str, float]) -> DataFrame:
    """Score by logit for stable ordering; retain clipped logistic probability."""
    logit = (
        F.lit(coefficients["beta_0"])
        + F.lit(coefficients["beta_B"]) * F.log1p(F.col("baseline_score"))
        + F.lit(coefficients["alpha"]) * F.col("context_contribution")
    )
    return candidates.withColumn("logit", logit).withColumn("probability", sigmoid_expr(F.col("logit")))


def rank_candidates(scored: DataFrame, score_column: str = "logit", k: int = 20) -> DataFrame:
    """Rank candidates with the established AppID secondary ordering."""
    order = Window.partitionBy("user_id").orderBy(F.desc(score_column), F.asc("candidate_app_id"))
    return scored.withColumn("rank", F.row_number().over(order)).filter(F.col("rank") <= k).select(
        "user_id", "rank", "candidate_app_id", "logit", "probability"
    )


def read_keyed_split(spark: SparkSession, game_path: Path, time_path: Path, split_name: str):
    """Parse and integrity-check one official user-keyed SCGRec split."""
    def lines(path: Path, alias: str) -> DataFrame:
        fields = F.split(F.col("value"), ",")
        return spark.read.text(str(path)).select(fields.alias("fields")).select(
            F.element_at("fields", 1).alias("user_id"), F.col("fields").alias(alias)
        )

    games, times = lines(game_path, "game_fields"), lines(time_path, "time_fields")
    if games.groupBy("user_id").count().filter(F.col("count") != 1).limit(1).count():
        raise ValueError(f"{split_name} game file has duplicate user keys")
    if times.groupBy("user_id").count().filter(F.col("count") != 1).limit(1).count():
        raise ValueError(f"{split_name} time file has duplicate user keys")
    game_only = games.select("user_id").join(times.select("user_id"), "user_id", "left_anti").limit(1).count()
    time_only = times.select("user_id").join(games.select("user_id"), "user_id", "left_anti").limit(1).count()
    if game_only or time_only:
        raise ValueError(f"{split_name} game/time user keys differ")
    paired = games.join(times, "user_id", "inner")
    if paired.filter(F.size("game_fields") != F.size("time_fields")).limit(1).count():
        raise ValueError(f"{split_name} game/time arrays differ in length")
    pairs = paired.select("user_id", "game_fields", F.explode(F.slice("game_fields", 2, F.size("game_fields") - 1)).alias("app_text"))
    pairs = pairs.withColumn("app_id", F.col("app_text").cast("int")).select("user_id", "app_id")
    if pairs.filter(F.col("app_id").isNull()).limit(1).count():
        raise ValueError(f"{split_name} contains invalid AppIDs")
    if pairs.groupBy("user_id", "app_id").count().filter(F.col("count") != 1).limit(1).count():
        raise ValueError(f"{split_name} contains duplicate user-game pairs")
    return pairs.cache()


def metric_tables(ranked: DataFrame, relevant: DataFrame, users: DataFrame, ks: list[int]):
    """Compute macro precision, recall, NDCG and per-user records."""
    summaries: dict[str, Any] = {}
    per_user_frames = []
    for k in ks:
        hits = ranked.filter(F.col("rank") <= k).join(
            relevant.select("user_id", F.col("app_id").alias("candidate_app_id")),
            ["user_id", "candidate_app_id"], "inner",
        ).withColumn("gain", F.lit(1.0) / (F.log(F.col("rank") + 1.0) / F.lit(math.log(2.0)))).groupBy("user_id").agg(
            F.count("*").alias("hits"), F.sum("gain").alias("dcg")
        )
        rel_counts = relevant.groupBy("user_id").agg(F.countDistinct("app_id").alias("relevant_count"))
        per_user = users.join(rel_counts, "user_id", "left").join(hits, "user_id", "left").fillna(
            {"relevant_count": 0, "hits": 0, "dcg": 0.0}
        ).withColumn("precision", F.col("hits") / F.lit(float(k))).withColumn(
            "recall", F.when(F.col("relevant_count") > 0, F.col("hits") / F.col("relevant_count")).otherwise(0.0)
        )
        per_user = per_user.withColumn(
            "idcg", F.expr(f"aggregate(sequence(1, greatest(1, least(relevant_count, {k}))), cast(0.0 as double), (acc, i) -> acc + 1.0 / log2(i + 1))")
        ).withColumn("ndcg", F.when(F.col("idcg") > 0, F.col("dcg") / F.col("idcg")).otherwise(0.0))
        row = per_user.agg(F.avg("precision").alias("precision"), F.avg("recall").alias("recall"), F.avg("ndcg").alias("ndcg"), F.count("*").alias("evaluated_users")).first().asDict()
        summaries[str(k)] = {key: int(value) if key == "evaluated_users" else float(value) for key, value in row.items()}
        per_user_frames.append(per_user.select("user_id", "relevant_count", "hits", "precision", "recall", "ndcg").withColumn("k", F.lit(k)))
    return summaries, per_user_frames[0].unionByName(per_user_frames[1])


def validate_probabilities(scored: DataFrame, label: str) -> dict[str, Any]:
    """Fail on non-finite model outputs and summarize probability range."""
    invalid = scored.filter(
        F.col("logit").isNull() | F.isnan("logit") | (F.abs("logit") == F.lit(float("inf")))
        | F.col("probability").isNull() | F.isnan("probability")
        | (F.col("probability") < 0.0) | (F.col("probability") > 1.0)
    ).limit(1).count()
    if invalid:
        raise ValueError(f"{label} contains invalid logits or probabilities")
    row = scored.agg(
        F.count("*").alias("rows"), F.min("probability").alias("min_probability"),
        F.max("probability").alias("max_probability"),
        F.sum((F.col("probability") <= 1e-15).cast("long")).alias("near_zero_probability_rows"),
        F.sum((F.col("probability") >= 1.0 - 1e-15).cast("long")).alias("near_one_probability_rows"),
    ).first().asDict()
    row["all_probabilities_valid"] = True
    return row


def compare_alpha_zero(v8_scores: DataFrame, scored: DataFrame, alpha0: dict[str, float]) -> dict[str, Any]:
    """Compare model alpha-zero candidate order to v8 baseline scores."""
    scored = scored.select("user_id", "candidate_app_id", "logit")
    reference = v8_scores.select("user_id", "candidate_app_id", F.col("recommendation_score").alias("baseline_score"))
    left_only = reference.select("user_id", "candidate_app_id").join(scored.select("user_id", "candidate_app_id"), ["user_id", "candidate_app_id"], "left_anti").count()
    right_only = scored.select("user_id", "candidate_app_id").join(reference.select("user_id", "candidate_app_id"), ["user_id", "candidate_app_id"], "left_anti").count()
    ref_rank = Window.partitionBy("user_id").orderBy(F.desc("baseline_score"), F.asc("candidate_app_id"))
    model_rank = Window.partitionBy("user_id").orderBy(F.desc("logit"), F.asc("candidate_app_id"))
    a = reference.withColumn("reference_rank", F.row_number().over(ref_rank)).select("user_id", "candidate_app_id", "reference_rank")
    b = scored.withColumn("model_rank", F.row_number().over(model_rank)).select("user_id", "candidate_app_id", "model_rank")
    mismatches = a.join(b, ["user_id", "candidate_app_id"], "inner").filter(F.col("reference_rank") != F.col("model_rank")).count()
    return {
        "alpha": 0.0,
        "beta_B": alpha0["beta_B"],
        "beta_B_strictly_positive": alpha0["beta_B"] > 0,
        "reference_only_candidates": left_only,
        "model_only_candidates": right_only,
        "candidate_rank_mismatches": mismatches,
        "exact_candidate_and_rank_equivalence": not (left_only or right_only or mismatches),
        "comparison_scope": "all candidate ranks where saved v8 scores exist; ranking uses unsaturated logit",
    }


def setup_spark(config: dict[str, Any], app_name: str) -> SparkSession:
    """Create Spark with recorded local settings."""
    runtime = config["runtime"]
    os.environ["SPARK_LOCAL_IP"] = runtime["local_ip"]
    return (
        SparkSession.builder.appName(app_name).master(runtime["master"])
        .config("spark.driver.memory", runtime["driver_memory"])
        .config("spark.driver.host", runtime["driver_host"])
        .config("spark.driver.bindAddress", runtime["driver_bind_address"])
        .config("spark.sql.shuffle.partitions", str(runtime["shuffle_partitions"]))
        .config("spark.sql.adaptive.enabled", str(runtime["adaptive_enabled"]).lower())
        .getOrCreate()
    )


def short_windows_path(path: Path) -> str:
    """Return a Windows 8.3 path suitable for Spark's Java launcher."""
    buffer = ctypes.create_unicode_buffer(32768)
    length = ctypes.windll.kernel32.GetShortPathNameW(str(path), buffer, len(buffer))
    if not length or length >= len(buffer):
        raise OSError(f"Could not get a short path for Spark runtime directory: {path}")
    return buffer.value


def configure_spark_windows_runtime(output_dir: Path) -> str:
    """Keep Spark launcher temp files inside this run and use the active venv."""
    temp_dir = output_dir / "launcher_temp"
    temp_dir.mkdir(parents=True, exist_ok=False)
    short_temp = short_windows_path(temp_dir)
    configured_spark_home = os.environ.get("SPARK_HOME")
    spark_home = Path(configured_spark_home) if configured_spark_home else (
        Path(sys.executable).parents[1] / "Lib" / "site-packages" / "pyspark"
    )
    os.environ["SPARK_HOME"] = short_windows_path(spark_home)
    os.environ["TEMP"] = short_temp
    os.environ["TMP"] = short_temp
    tempfile.tempdir = short_temp
    return short_temp


def run(config_path: Path, pilot: bool = False, pilot_version: int = 1) -> None:
    """Execute the configured experiment; do not invoke during code-only setup."""
    # File layout is <project>/data/processed/Student_B_Graph_Analytics/src/.
    project_root = Path(__file__).resolve().parents[4]
    config = load_config(config_path)
    config["_project_root"] = project_root
    paths = {key: resolve_path(project_root, value) for key, value in config["paths"].items()}
    pilot_inputs = {
        "l1_parquet", "l2_parquet", "shared_audience_edges", "directed_graph_edges",
        "graph_build_report", "metadata_context_edges", "metadata_context_report",
        "v8_report", "validation_game", "validation_time",
    }
    required_paths = [key for key in paths if key != "output_root" and (not pilot or key in pilot_inputs)]
    missing = [str(paths[key]) for key in required_paths if not paths[key].exists()]
    if missing:
        raise FileNotFoundError("Required configured inputs are missing:\n" + "\n".join(missing))
    if config["runtime"]["spark_version_expected"] != "4.2.0":
        raise ValueError("This run is configured against the verified Spark 4.2.0 artifact lineage")
    if pilot_version not in (1, 2):
        raise ValueError("Supported pilot versions are 1 and 2")
    output_name = f"probabilistic_recommender_pilot_v{pilot_version}" if pilot else config["output_name"]
    output_dir = paths["output_root"] / output_name
    if output_dir.exists():
        raise FileExistsError(f"Refusing to overwrite existing output directory: {output_dir}")
    output_dir.mkdir(parents=True)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    file_handler = logging.FileHandler(output_dir / "execution.log", encoding="utf-8")
    file_handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    LOGGER.setLevel(logging.INFO)
    LOGGER.addHandler(file_handler)
    started = time.perf_counter()
    report: dict[str, Any] = {
        "status": "RUNNING", "created_utc": datetime.now(timezone.utc).isoformat(),
        "run_mode": "pilot" if pilot else "full",
        "config_path": str(config_path), "output_dir": str(output_dir),
        "source_hashes": {"runner": sha256_path(Path(__file__).resolve()), "config": sha256_path(config_path)},
        "inputs": {key: str(value) for key, value in paths.items()},
        "probability_interpretation": config["evaluation"]["probability_scope"],
    }
    if os.name == "nt":
        report["runtime_temp_path"] = configure_spark_windows_runtime(output_dir)
    spark = setup_spark(config, config["run_name"])
    try:
        if spark.version != config["runtime"]["spark_version_expected"]:
            raise ValueError(f"Expected Spark {config['runtime']['spark_version_expected']}, found {spark.version}")
        report["runtime"] = {"spark_version": spark.version, "python": sys.version.split()[0], "java_home": os.environ.get("JAVA_HOME"), "os": platform.platform(), **config["runtime"]}
        frames = {
            "l1": spark.read.parquet(str(paths["l1_parquet"])),
            "baseline_edges": spark.read.parquet(str(paths["shared_audience_edges"])),
            "graph_edges": spark.read.parquet(str(paths["directed_graph_edges"])),
            "context_edges": spark.read.parquet(str(paths["metadata_context_edges"])),
        }
        if not pilot:
            frames["v8_scores"] = spark.read.parquet(str(paths["v8_scores"]))
            frames["v8_top20"] = spark.read.parquet(str(paths["v8_top20"]))
        report["schemas"] = validate_input_schemas(frames)
        v8_lineage = json.loads(paths["v8_report"].read_text(encoding="utf-8"))
        context_lineage = json.loads(paths["metadata_context_report"].read_text(encoding="utf-8"))
        if v8_lineage.get("status") != "COMPLETED":
            raise ValueError("Configured v8 baseline report is not COMPLETED")
        if context_lineage.get("status") != "COMPLETED":
            raise ValueError("Configured Stage A v3 metadata-context report is not COMPLETED")
        if int(v8_lineage.get("counts", {}).get("eligible_candidate_pairs_after_seen_filter", -1)) != 9_836_175:
            raise ValueError("Configured v8 report has an unexpected candidate-pair count")
        report["artifact_lineage"] = {
            "v8_status": v8_lineage["status"],
            "v8_candidate_pairs": v8_lineage["counts"]["eligible_candidate_pairs_after_seen_filter"],
            "metadata_context_status": context_lineage["status"],
            "metadata_context_formula": context_lineage.get("formula"),
        }
        graph_preflight = preflight_graph_lineage(
            spark, frames["l1"], frames["graph_edges"], frames["baseline_edges"], paths["graph_build_report"], config
        )
        report["graph_membership_preflight"] = graph_preflight
        if not graph_preflight["edge_equivalence_passed"]:
            raise ValueError("Existing graph edges failed exact equivalence preflight")
        cohort, cohort_summary = select_training_users(frames["l1"], config)
        report["training_cohort"] = cohort_summary
        cohort.write.mode("errorifexists").parquet(str(output_dir / "training_cohort_users_parquet"))
        edges = canonical_edges(frames["baseline_edges"], frames["context_edges"]).persist(StorageLevel.MEMORY_AND_DISK)
        context_key_check = frames["baseline_edges"].select(
            F.col("source_app_id").cast("int").alias("src_app_id"), F.col("candidate_app_id").cast("int").alias("dst_app_id")
        ).join(edges.select("src_app_id", "dst_app_id"), ["src_app_id", "dst_app_id"], "left_anti").count()
        if context_key_check:
            raise ValueError(f"Context features are missing for {context_key_check} baseline edges")
        training, training_report = build_training_pairs(frames["l1"], cohort, edges, config)
        report["training_examples"] = training_report
        report["training_feature_scale_diagnostics"] = candidate_feature_diagnostics(training)
        training.write.mode("errorifexists").parquet(str(output_dir / "training_examples_parquet"))

        coefficients: list[dict[str, float]] = []
        validation_pairs = read_keyed_split(spark, paths["validation_game"], paths["validation_time"], "validation")
        validation_users = validation_pairs.select("user_id").distinct()
        train_validation_overlap = frames["l1"].select("user_id", "app_id").join(validation_pairs, ["user_id", "app_id"], "inner").count()
        if train_validation_overlap != 0:
            raise ValueError("L1/validation interaction overlap detected")
        validation_history = frames["l1"].select("user_id", "app_id").join(validation_users, "user_id", "inner").dropDuplicates()
        validation_candidates = build_unseen_candidate_features(validation_history, edges)
        report["evaluation_integrity"] = {
            "validation_users": validation_users.count(),
            "train_validation_overlapping_pairs": train_validation_overlap,
            "validation_labels_used_for_training": False,
            "test_split_read": False if pilot else None,
        }

        validation_metrics_by_alpha = []
        validation_ranked_by_alpha: dict[float, DataFrame] = {}
        alpha_grid = [0.0, 0.5, 1.0] if pilot else config["model"]["alphas"]
        for alpha in alpha_grid:
            alpha = float(alpha)
            params = fit_fixed_alpha_model(training, alpha, config)
            coefficients.append(params)
            valid_scored = score_candidates(validation_candidates, params)
            probability_report = validate_probabilities(valid_scored, f"validation alpha={alpha}")
            valid_ranked = rank_candidates(valid_scored, "logit", max(config["evaluation"]["k_values"])).persist(StorageLevel.MEMORY_AND_DISK)
            metrics, _ = metric_tables(valid_ranked, validation_pairs, validation_users, config["evaluation"]["k_values"])
            validation_metrics_by_alpha.append({"alpha": alpha, "coefficients": params, "metrics": metrics, "probability_diagnostics": probability_report})
            validation_ranked_by_alpha[alpha] = valid_ranked
        if pilot:
            report.update({
                "status": "PILOT_COMPLETED",
                "pilot_alpha_values": alpha_grid,
                "pilot_validation_diagnostics_only": True,
                "validation_metrics_by_alpha": validation_metrics_by_alpha,
                "model_coefficients": coefficients,
                "training_feature_scale_diagnostics": report["training_feature_scale_diagnostics"],
                "validation_candidate_pairs": validation_candidates.count(),
                "runtime_seconds": round(time.perf_counter() - started, 3),
                "test_labels_read_or_used": False,
                "note": "Pilot alpha results are diagnostics only; no alpha selection or test evaluation was performed.",
            })
            write_json(report, output_dir / "pilot_report.json")
            LOGGER.info("Pilot completed; validation diagnostics only, no test evaluation")
            return
        selected = sorted(validation_metrics_by_alpha, key=lambda row: (-row["metrics"]["20"]["ndcg"], row["alpha"]))[0]
        selected_alpha = float(selected["alpha"])
        selected_params = next(item for item in coefficients if item["alpha"] == selected_alpha)
        write_json({
            "selection_metric": "mean validation NDCG@20", "selected_alpha": selected_alpha,
            "tie_break": "smaller alpha", "grid": validation_metrics_by_alpha,
        }, output_dir / "validation_alpha_selection.json")
        write_json({"models_by_alpha": coefficients}, output_dir / "model_coefficients.json")

        # Construct the test population only after validation has frozen alpha.
        test_pairs = read_keyed_split(spark, paths["test_game"], paths["test_time"], "test")
        test_users = test_pairs.select("user_id").distinct()
        overlap = config["evaluation"]["known_test_train_overlap"]
        overlap_condition = (F.col("user_id") == F.lit(str(overlap["user_id"]))) & (F.col("app_id") == F.lit(int(overlap["app_id"])))
        documented_overlap_count = test_pairs.filter(overlap_condition).count()
        if documented_overlap_count != 1:
            raise ValueError(f"Expected exactly one documented test-pair overlap to exclude; found {documented_overlap_count}")
        test_relevance = test_pairs.filter(~overlap_condition)
        test_history = frames["l1"].select("user_id", "app_id").join(test_users, "user_id", "inner").dropDuplicates()
        remaining_l1_test_overlap = test_history.join(test_relevance, ["user_id", "app_id"], "inner").count()
        if remaining_l1_test_overlap:
            raise ValueError(f"Found {remaining_l1_test_overlap} L1/test overlaps after documented exclusion")
        test_candidates = build_unseen_candidate_features(test_history, edges).persist(StorageLevel.MEMORY_AND_DISK)

        # Alpha-zero rank comparison uses the same full test candidate set and
        # compares unsaturated logits to the exact v8 baseline candidate ranks.
        alpha0 = next(item for item in coefficients if item["alpha"] == 0.0)
        alpha0_test_scored = score_candidates(test_candidates, alpha0)
        alpha0_equivalence = compare_alpha_zero(frames["v8_scores"], alpha0_test_scored, alpha0)
        model_top20 = rank_candidates(alpha0_test_scored, "logit", 20).select(
            "user_id", "rank", F.col("candidate_app_id").alias("model_app_id")
        )
        reference_top20 = frames["v8_top20"].select(
            "user_id", "rank", F.col("candidate_app_id").alias("reference_app_id")
        )
        top20_join = model_top20.join(reference_top20, ["user_id", "rank"], "full")
        alpha0_equivalence["top20_reference_rank_mismatches"] = top20_join.filter(
            F.col("model_app_id").isNull() | F.col("reference_app_id").isNull()
            | (F.col("model_app_id") != F.col("reference_app_id"))
        ).count()
        alpha0_equivalence["top20_reference_comparison_note"] = "All-candidate ranks are compared separately; Top-20 comparison is expected to match only if fitted beta_B is strictly positive and scores are untied."
        write_json(alpha0_equivalence, output_dir / "alpha_zero_equivalence.json")
        final_scored = score_candidates(test_candidates, selected_params).persist(StorageLevel.MEMORY_AND_DISK)
        test_probability_report = validate_probabilities(final_scored, "test selected model")
        test_ranked = rank_candidates(final_scored, "logit", max(config["evaluation"]["k_values"])).persist(StorageLevel.MEMORY_AND_DISK)
        test_metrics, test_per_user = metric_tables(test_ranked, test_relevance, test_users, config["evaluation"]["k_values"])
        test_ranked.write.mode("errorifexists").parquet(str(output_dir / "test_ranked_parquet"))
        test_per_user.write.mode("errorifexists").parquet(str(output_dir / "test_per_user_metrics_parquet"))
        final_scored.write.mode("errorifexists").parquet(str(output_dir / "test_candidate_probabilities_parquet"))
        report.update({
            "status": "COMPLETED", "selected_alpha": selected_alpha,
            "selected_coefficients": selected_params,
            "validation_metrics_by_alpha": validation_metrics_by_alpha,
            "test_metrics": test_metrics,
            "test_probability_diagnostics": test_probability_report,
            "alpha_zero_equivalence": alpha0_equivalence,
            "test_relevance_pairs_after_overlap_exclusion": test_relevance.count(),
            "candidate_coverage": {
                "validation_candidate_pairs": validation_candidates.count(),
                "test_candidate_pairs": test_candidates.count(),
                "test_heldout_targets_in_candidates": test_relevance.join(
                    test_candidates.select("user_id", F.col("candidate_app_id").alias("app_id")), ["user_id", "app_id"], "left_semi"
                ).count(),
            },
            "runtime_seconds": round(time.perf_counter() - started, 3),
            "limitations": [
                "Graph build report and hash-member count match the documented sample, but no historical contributor manifest exists to prove exact member identity.",
                "Negative labels are sampled unobserved items; reported probabilities are conditional on this sample design.",
                "Validation probabilities are used for ranking selection; calibration is not claimed.",
            ],
        })
        write_json(report, output_dir / "run_report.json")
        LOGGER.info("Probabilistic run completed with validation-selected alpha %.1f", selected_alpha)
    except Exception as exc:
        report.update({"status": "FAILED", "error": f"{type(exc).__name__}: {exc}", "runtime_seconds": round(time.perf_counter() - started, 3)})
        write_json(report, output_dir / "run_report.json")
        raise
    finally:
        spark.stop()


def main() -> None:
    """Parse CLI arguments and start the experiment only when explicitly run."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--config", type=Path,
        default=Path(__file__).resolve().parents[1] / "config" / "probabilistic_recommender_v1.json",
    )
    parser.add_argument(
        "--pilot", action="store_true",
        help="Run training preparation and validation diagnostics for alpha 0.0, 0.5, and 1.0 only; skip test data and test evaluation.",
    )
    parser.add_argument("--pilot-version", type=int, choices=(1, 2), default=1,
                        help="Select a separate pilot output folder; use 2 for the Newton pilot.")
    parser.add_argument("--resume-test-evaluation", action="store_true",
                        help="Run test evaluation only using the saved validation-selected alpha and coefficients.")
    args = parser.parse_args()
    config_path = args.config.resolve()
    if args.resume_test_evaluation:
        if args.pilot:
            parser.error("--resume-test-evaluation cannot be combined with --pilot")
        run_test_recovery(config_path)
    else:
        run(config_path, pilot=args.pilot, pilot_version=args.pilot_version)


if __name__ == "__main__":
    main()
