"""Run the Stage A v6 Variant A exact-equivalence gate only.

This runner ends after candidate-key, available candidate-score, and Top-20
comparisons. It does not construct metadata features or evaluate held-out labels.
"""
from __future__ import annotations

import ctypes
import hashlib
import json
import logging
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
import pyarrow.dataset as arrow_ds
import pyarrow.compute as arrow_pc

BASE = Path(__file__).resolve().parents[1]
LOG = logging.getLogger("variant_a_equivalence_v5")
KNOWN_OVERLAP = {"user_id": "76561197973222695", "app_id": 220}


def resolve(value: str) -> Path:
    path = Path(value)
    return path if path.is_absolute() else BASE / path


def write_json(value: dict[str, Any], path: Path) -> None:
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False, default=str), encoding="utf-8")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def manifest(path: Path) -> list[dict[str, Any]]:
    files = [path] if path.is_file() else sorted(p for p in path.rglob("*") if p.is_file())
    return [{"path": str(p), "bytes": p.stat().st_size,
             "modified": datetime.fromtimestamp(p.stat().st_mtime).isoformat()} for p in files]


def short_windows_path(path: Path) -> str:
    buf = ctypes.create_unicode_buffer(32768)
    n = ctypes.windll.kernel32.GetShortPathNameW(str(path), buf, len(buf))
    if not n or n >= len(buf):
        raise OSError(f"Could not obtain a short path for {path}")
    return buf.value


def configure_runtime(output_dir: Path) -> str:
    """Use this run's temp folder and the dedicated venv's Spark distribution."""
    temp_dir = output_dir / "launcher_temp"
    temp_dir.mkdir(parents=True, exist_ok=False)
    short_temp = short_windows_path(temp_dir)
    spark_home = Path(sys.executable).parents[1] / "Lib" / "site-packages" / "pyspark"
    os.environ["SPARK_HOME"] = short_windows_path(spark_home)
    os.environ["TEMP"] = short_temp
    os.environ["TMP"] = short_temp
    tempfile.tempdir = short_temp
    return short_temp


def configure_logging(path: Path) -> None:
    LOG.setLevel(logging.INFO)
    LOG.handlers.clear()
    fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
    for h in (logging.StreamHandler(sys.stdout), logging.FileHandler(path, encoding="utf-8")):
        h.setFormatter(fmt)
        LOG.addHandler(h)


def preflight_saved_recommendations(path: Path, expected: dict[str, Any]) -> dict[str, Any]:
    """Read and validate the configured saved recommendation path before Spark starts."""
    if not path.exists():
        raise FileNotFoundError(f"Configured saved_recommendations path does not exist: {path}")
    dataset = arrow_ds.dataset(str(path), format="parquet")
    schema = dataset.schema
    required = expected["required_fields"]
    missing = [name for name in required if name not in schema.names]
    if missing:
        raise ValueError(f"Configured saved_recommendations is missing fields {missing}: {path}")
    # Scan only the required columns to prove the Parquet data is readable.
    table = dataset.to_table(columns=required)
    row_count = table.num_rows
    null_counts = {name: table[name].null_count for name in required}
    distinct_users = arrow_pc.count_distinct(table["user_id"]).as_py()
    rank_counts = {str(row["values"]): int(row["counts"]) for row in arrow_pc.value_counts(table["rank"]).to_pylist()}
    expected_rows = int(expected["expected_rows"])
    expected_users = int(expected["expected_users"])
    expected_per_rank = int(expected["expected_rows_per_rank"])
    passed = (row_count == expected_rows and distinct_users == expected_users
              and not any(null_counts.values())
              and set(rank_counts) == {str(i) for i in range(1, 21)}
              and all(value == expected_per_rank for value in rank_counts.values()))
    return {"path": str(path), "exists": True, "readable": True, "schema": str(schema),
            "required_fields": required, "missing_fields": missing, "rows": row_count,
            "distinct_users": int(distinct_users), "rank_counts": rank_counts,
            "null_counts": null_counts, "passed": passed}


def compare_edge_tables(saved: DataFrame, graph: DataFrame, regenerated: DataFrame) -> dict[str, Any]:
    """Compare equivalent graph columns, then shared_users only to baseline reconstruction."""
    # Normalize field names and numeric types only for exact edge-integrity joins.
    # Variant A scoring retains the original integer AppID columns below.
    required = {
        "saved": {"source_app_id", "candidate_app_id", "co_purchase_score", "neighbor_rank"},
        "graph": {"src_app_id", "dst_app_id", "weight", "source_rank"},
        "regenerated": {"source_app_id", "candidate_app_id", "co_purchase_score", "neighbor_rank"},
    }
    for name, frame in (("saved", saved), ("graph", graph), ("regenerated", regenerated)):
        missing = required[name] - set(frame.columns)
        if missing:
            raise ValueError(f"{name} edge schema lacks required semantic fields {sorted(missing)}")
    left = saved.select(F.col("source_app_id").cast("long").alias("src"),
                        F.col("candidate_app_id").cast("long").alias("dst"),
                        F.col("co_purchase_score").cast("double").alias("weight"),
                        F.col("neighbor_rank").cast("int").alias("rank"))
    right = graph.select(F.col("src_app_id").cast("long").alias("src"),
                         F.col("dst_app_id").cast("long").alias("dst"),
                         F.col("weight").cast("double").alias("weight"),
                         F.col("source_rank").cast("int").alias("rank"))
    keys = ["src", "dst"]
    a_count, b_count = left.count(), right.count()
    a_dup = left.groupBy(*keys).count().filter(F.col("count") != 1).count()
    b_dup = right.groupBy(*keys).count().filter(F.col("count") != 1).count()
    a_only = left.select(*keys).join(right.select(*keys), keys, "left_anti").count()
    b_only = right.select(*keys).join(left.select(*keys), keys, "left_anti").count()
    both = left.alias("a").join(right.alias("b"), keys, "inner")
    weights = both.filter(F.col("a.weight") != F.col("b.weight")).count()
    ranks = both.filter(F.col("a.rank") != F.col("b.rank")).count()
    graph_check = {"saved_edge_rows": a_count, "graph_edge_rows": b_count,
                   "saved_duplicate_pairs": a_dup, "graph_duplicate_pairs": b_dup,
                   "saved_only_pairs": a_only, "graph_only_pairs": b_only,
                   "weight_differences": weights, "neighbor_rank_differences": ranks,
                   "passed": a_count == b_count and not any([a_dup, b_dup, a_only, b_only, weights, ranks])}
    if not graph_check["passed"]:
        raise ValueError(f"Saved edge table and directed graph differ: {graph_check}")

    shared_result: dict[str, Any] = {"available_in_saved": "shared_users" in saved.columns,
                                     "available_in_regenerated": "shared_users" in regenerated.columns,
                                     "compared_to_graph": False, "passed": True,
                                     "reason": "shared_users is not required from the graph edge table"}
    if "shared_users" in saved.columns and "shared_users" in regenerated.columns:
        ref = regenerated.select(F.col("source_app_id").cast("long").alias("src"),
                                 F.col("candidate_app_id").cast("long").alias("dst"),
                                 F.col("shared_users").cast("long").alias("shared_users"))
        sv = saved.select(F.col("source_app_id").cast("long").alias("src"),
                          F.col("candidate_app_id").cast("long").alias("dst"),
                          F.col("shared_users").cast("long").alias("shared_users"))
        shared_join = sv.alias("a").join(ref.alias("b"), keys, "full")
        missing = shared_join.filter(F.col("a.src").isNull() | F.col("b.src").isNull()).count()
        different = shared_join.filter(F.col("a.shared_users") != F.col("b.shared_users")).count()
        shared_result = {"available_in_saved": True, "available_in_regenerated": True,
                         "compared_to_graph": False, "saved_vs_variant_a_regenerated_missing_pairs": missing,
                         "shared_user_count_differences": different,
                         "passed": missing == 0 and different == 0}
    graph_check["shared_users_separate_check"] = shared_result
    graph_check["passed"] = graph_check["passed"] and shared_result["passed"]
    if not graph_check["passed"]:
        raise ValueError(f"Saved edge equivalence gate failed: {graph_check}")
    return graph_check


def compare_pair_sets(current: DataFrame, reference: DataFrame) -> dict[str, Any]:
    keys = ["user_id", "candidate_app_id"]
    a, b = current.select(*keys).distinct(), reference.select(*keys).distinct()
    a_count, b_count = a.count(), b.count()
    a_only = a.join(b, keys, "left_anti").count()
    b_only = b.join(a, keys, "left_anti").count()
    a_dups = current.groupBy(*keys).count().filter(F.col("count") != 1).count()
    b_dups = reference.groupBy(*keys).count().filter(F.col("count") != 1).count()
    result = {"current_candidate_pairs": a_count, "diagnostic_a_candidate_pairs": b_count,
              "current_only_pairs": a_only, "diagnostic_a_only_pairs": b_only,
              "current_duplicate_pairs": a_dups, "diagnostic_a_duplicate_pairs": b_dups,
              "passed": a_count == b_count and not any([a_only, b_only, a_dups, b_dups])}
    return result


def compare_available_scores(current: DataFrame, reference: DataFrame) -> dict[str, Any]:
    """Compare every diagnostic-A score row actually retained in v4 (893 rows)."""
    keys = ["user_id", "candidate_app_id"]
    a = current.select(*keys, F.col("recommendation_score").alias("current_score"))
    b = reference.select(*keys, F.col("recommendation_score").alias("diagnostic_a_score"))
    a_count, b_count = a.count(), b.count()
    a_only = a.select(*keys).join(b.select(*keys), keys, "left_anti").count()
    b_only = b.select(*keys).join(a.select(*keys), keys, "left_anti").count()
    joined = a.join(b, keys, "inner")
    unequal = joined.filter(F.col("current_score") != F.col("diagnostic_a_score"))
    unequal_count = unequal.count()
    max_abs = joined.select(F.max(F.abs(F.col("current_score") - F.col("diagnostic_a_score"))).alias("d")).first()["d"] or 0.0
    result = {"current_rows_for_reference_users": a_count, "diagnostic_a_saved_score_rows": b_count,
              "current_only_pairs": a_only, "diagnostic_a_only_pairs": b_only,
              "unequal_score_rows": unequal_count, "maximum_absolute_score_difference": float(max_abs),
              "exact_comparison_scope": "all eligible candidate scores saved for diagnostic A's three affected users; full all-user score table was not retained by diagnostic v4",
              "passed": a_count == b_count and a_only == 0 and b_only == 0 and unequal_count == 0}
    return result


def compare_top20(current: DataFrame, reference: DataFrame) -> tuple[dict[str, Any], DataFrame]:
    keys = ["user_id", "rank"]
    a = current.select(*keys, F.col("candidate_app_id").cast("long").alias("current_app_id"),
                       F.col("score").cast("double").alias("current_score"))
    b = reference.select(*keys, F.col("candidate_app_id").cast("long").alias("diagnostic_a_app_id"),
                         F.col("recommendation_score").cast("double").alias("diagnostic_a_score"))
    joined = a.alias("a").join(b.alias("b"), keys, "full")
    changed = joined.filter(
        F.col("a.current_app_id").isNull() | F.col("b.diagnostic_a_app_id").isNull() |
        (F.col("a.current_app_id") != F.col("b.diagnostic_a_app_id")) |
        (F.col("a.current_score") != F.col("b.diagnostic_a_score")))
    changed_rows = changed.count()
    by_item = a.alias("a").join(b.alias("b"),
        (F.col("a.user_id") == F.col("b.user_id")) & (F.col("a.current_app_id") == F.col("b.diagnostic_a_app_id")), "inner")
    rank_diffs = by_item.filter(F.col("a.rank") != F.col("b.rank")).count()
    score_diffs = by_item.filter(F.col("a.current_score") != F.col("b.diagnostic_a_score")).count()
    max_abs = by_item.select(F.max(F.abs(F.col("a.current_score") - F.col("b.diagnostic_a_score"))).alias("d")).first()["d"] or 0.0
    result = {"current_top20_rows": a.count(), "diagnostic_a_top20_rows": b.count(),
              "top20_user_rank_rows_different": changed_rows, "rank_differences_for_common_items": rank_diffs,
              "score_differences_for_common_items": score_diffs,
              "maximum_absolute_score_difference_for_common_items": float(max_abs),
              "passed": a.count() == b.count() and changed_rows == 0 and rank_diffs == 0 and score_diffs == 0}
    return result, changed


def main() -> None:
    config_path = BASE / "config" / "stage_a_variant_a_equivalence_v8.json"
    config = json.loads(config_path.read_text(encoding="utf-8-sig"))
    paths = {k: resolve(v) for k, v in config["paths"].items()}
    output_dir = paths["output_root"] / config["run_name"]
    if output_dir.exists():
        raise FileExistsError(f"Refusing to overwrite existing output: {output_dir}")
    output_dir.mkdir(parents=True)
    configure_logging(output_dir / "execution.log")
    write_json({"config": config, "config_path": str(config_path)}, output_dir / "configuration_used.json")
    try:
        saved_preflight = preflight_saved_recommendations(paths["saved_recommendations"], config["saved_recommendation_preflight"])
    except Exception as exc:
        saved_preflight = {"path": str(paths["saved_recommendations"]), "passed": False,
                           "failure": f"{type(exc).__name__}: {exc}"}
        write_json(saved_preflight, output_dir / "saved_recommendations_preflight.json")
        failure_report = {"status": "FAILED_BEFORE_SPARK", "config_path": str(config_path),
                          "output_dir": str(output_dir), "saved_recommendations_preflight": saved_preflight,
                          "resolved_inputs": {k: str(v) for k, v in paths.items()}}
        write_json(failure_report, output_dir / "run_report.json")
        LOG.exception("Saved recommendation path preflight stopped before Spark startup.")
        raise
    write_json(saved_preflight, output_dir / "saved_recommendations_preflight.json")
    if not saved_preflight["passed"]:
        failure_report = {"status": "FAILED_BEFORE_SPARK", "config_path": str(config_path),
                          "output_dir": str(output_dir), "saved_recommendations_preflight": saved_preflight,
                          "resolved_inputs": {k: str(v) for k, v in paths.items()}}
        write_json(failure_report, output_dir / "run_report.json")
        LOG.error("Saved recommendation path preflight failed; Spark comparison not started: %s", saved_preflight)
        raise ValueError(f"Saved recommendation preflight failed: {saved_preflight}")
    temp_path = configure_runtime(output_dir)
    report: dict[str, Any] = {
        "status": "RUNNING", "created_utc": datetime.now(timezone.utc).isoformat(),
        "output_dir": str(output_dir), "config_path": str(config_path),
        "provenance_limitation": config["provenance"],
        "saved_recommendations_preflight": saved_preflight,
        "runtime": {"python": sys.version.split()[0], "java_home": os.environ.get("JAVA_HOME"),
                    "spark_home": os.environ.get("SPARK_HOME"), "spark_temp": temp_path,
                    "os": platform.platform(), **config["spark"]},
        "source_hashes": {"runner": sha256_file(Path(__file__).resolve()), "config": sha256_file(config_path),
                          "diagnostic_report": sha256_file(paths["diagnostic_report"])},
        "input_file_manifest": {k: manifest(paths[k]) for k in paths if k != "output_root"},
        "inputs": {k: str(v) for k, v in paths.items()},
        "stages_not_run": ["metadata feature construction", "Jaccard similarity", "alpha tuning", "recommendation metrics", "test-set evaluation"],
    }
    os.environ["SPARK_LOCAL_IP"] = config["spark"]["local_ip"]
    spark = (SparkSession.builder.appName("StageAVariantAEquivalenceGateV8")
             .master(config["spark"]["master"])
             .config("spark.driver.memory", config["spark"]["driver_memory"])
             .config("spark.driver.host", config["spark"]["driver_host"])
             .config("spark.driver.bindAddress", config["spark"]["driver_bind_address"])
             .config("spark.sql.shuffle.partitions", str(config["spark"]["shuffle_partitions"]))
             .config("spark.sql.adaptive.enabled", str(config["spark"]["adaptive_enabled"]).lower())
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    report["runtime"]["spark_version"] = spark.version
    started = time.perf_counter()
    try:
        l1 = spark.read.parquet(str(paths["l1"]))
        test_raw = spark.read.text(str(paths["test_game"]))
        saved_edges = spark.read.parquet(str(paths["saved_edges"]))
        graph_edges = spark.read.parquet(str(paths["graph_edges"]))
        regenerated_edges = spark.read.parquet(str(paths["diagnostic_a_regenerated_edges"]))
        diag_top20 = spark.read.parquet(str(paths["diagnostic_a_top20"]))
        diag_candidate_keys = spark.read.parquet(str(paths["diagnostic_a_candidate_keys"]))
        diag_score_rows = spark.read.parquet(str(paths["diagnostic_a_scored_candidates_for_mismatch_users"]))
        saved_recs = spark.read.parquet(str(paths["saved_recommendations"]))
        if l1.schema["app_id"].dataType.simpleString() != "int":
            raise ValueError(f"Variant A requires integer L1 AppIDs; found {l1.schema['app_id'].dataType.simpleString()}")
        if saved_edges.schema["source_app_id"].dataType.simpleString() != "int" or saved_edges.schema["candidate_app_id"].dataType.simpleString() != "int":
            raise ValueError("Saved edge AppIDs are not integer typed; stop rather than silently cast")
        report["schemas"] = {"l1": l1.schema.simpleString(), "saved_edges": saved_edges.schema.simpleString(),
                              "graph_edges": graph_edges.schema.simpleString(),
                              "diagnostic_a_regenerated_edges": regenerated_edges.schema.simpleString(),
                              "diagnostic_a_top20": diag_top20.schema.simpleString(),
                              "diagnostic_a_candidate_keys": diag_candidate_keys.schema.simpleString(),
                              "diagnostic_a_saved_candidate_scores": diag_score_rows.schema.simpleString(),
                              "saved_recommendations": saved_recs.schema.simpleString()}
        edge_check = compare_edge_tables(saved_edges, graph_edges, regenerated_edges)
        report["edge_equivalence"] = edge_check

        # Match the original parser and the diagnostic A history operation:
        # parse user ID and app IDs from test_game; join L1 histories to users;
        # only then deduplicate each (user_id, app_id) pair.
        pieces = F.split(F.col("value"), ",")
        test_pairs = (test_raw.select(F.element_at(pieces, 1).alias("user_id"),
                                      F.explode(F.slice(pieces, 2, F.size(pieces) - 1)).alias("app_id"))
                      .withColumn("app_id", F.col("app_id").cast("int"))
                      .filter(F.col("user_id").isNotNull() & F.col("app_id").isNotNull()))
        test_pairs = test_pairs.filter(~((F.col("user_id") == KNOWN_OVERLAP["user_id"]) & (F.col("app_id") == KNOWN_OVERLAP["app_id"])))
        users = test_pairs.select("user_id").distinct().cache()
        test_pair_rows = test_pairs.count()
        user_count = users.count()
        if test_pair_rows != config["constants"]["expected_test_interactions_raw"] - 1 or user_count != config["constants"]["expected_test_users"]:
            raise ValueError(f"Unexpected Variant A test cohort: pairs={test_pair_rows}, users={user_count}")

        history = (l1.select("user_id", "app_id")
                   .join(users, "user_id", "inner")
                   .dropDuplicates(["user_id", "app_id"])
                   .persist(StorageLevel.MEMORY_AND_DISK))
        history_rows = history.count()
        edge_input = saved_edges.select(
            F.col("source_app_id"), F.col("candidate_app_id"), F.col("co_purchase_score"))
        # This is Variant A's original sum-only aggregation. Keep integer IDs
        # and do not add context or coverage measures to this groupBy.
        all_scores = (history.alias("h")
            .join(edge_input.alias("e"), F.col("h.app_id") == F.col("e.source_app_id"), "inner")
            .select(F.col("h.user_id").alias("user_id"),
                    F.col("e.candidate_app_id").alias("candidate_app_id"),
                    F.col("e.co_purchase_score").alias("score"))
            .groupBy("user_id", "candidate_app_id")
            .agg(F.sum("score").alias("recommendation_score"))
            .persist(StorageLevel.MEMORY_AND_DISK))
        score_rows = all_scores.count()
        seen = history.select("user_id", F.col("app_id").alias("candidate_app_id")).dropDuplicates()
        eligible = all_scores.join(seen, ["user_id", "candidate_app_id"], "left_anti").persist(StorageLevel.MEMORY_AND_DISK)
        eligible_rows = eligible.count()
        eligible_users = eligible.select("user_id").distinct().count()
        if eligible_users != config["constants"]["expected_test_users"] or eligible_rows != config["constants"]["expected_eligible_candidate_pairs"]:
            raise ValueError(f"Unexpected eligible candidate counts: rows={eligible_rows}, users={eligible_users}")
        eligible.write.mode("errorifexists").parquet(str(output_dir / "variant_a_eligible_candidate_scores_parquet"))
        candidate_counts = eligible.groupBy("user_id").agg(F.countDistinct("candidate_app_id").alias("candidate_count"))
        candidate_counts.write.mode("errorifexists").parquet(str(output_dir / "per_user_candidate_counts_parquet"))

        candidate_ref = diag_candidate_keys.select("user_id", F.col("candidate_app_id").cast("int").alias("candidate_app_id"))
        key_check = compare_pair_sets(eligible, candidate_ref)
        report["counts"] = {"raw_test_pairs_before_overlap_exclusion": test_pair_rows + 1,
                             "test_pairs_after_known_overlap_exclusion": test_pair_rows,
                             "test_users": user_count, "history_pairs_after_user_join_dedup": history_rows,
                             "candidate_score_rows_before_seen_filter": score_rows,
                             "eligible_candidate_pairs_after_seen_filter": eligible_rows,
                             "eligible_candidate_users": eligible_users,
                             "candidate_count_reference_rows": diag_candidate_keys.count()}
        report["candidate_pair_equivalence"] = key_check
        write_json(report, output_dir / "equivalence_report.json")
        LOG.info("Candidate key comparison: current=%d reference=%d missing=%d extra=%d.",
                 key_check["current_candidate_pairs"], key_check["diagnostic_a_candidate_pairs"],
                 key_check["diagnostic_a_only_pairs"], key_check["current_only_pairs"])
        if not key_check["passed"]:
            raise ValueError(f"Candidate-pair set gate failed: {key_check}")

        diag_score_users = diag_score_rows.select("user_id").distinct()
        current_available_scores = eligible.join(diag_score_users, "user_id", "inner")
        score_check = compare_available_scores(current_available_scores, diag_score_rows)
        report["candidate_score_equivalence"] = score_check
        if not score_check["passed"]:
            raise ValueError(f"Exact available candidate-score gate failed: {score_check}")

        rank_window = Window.partitionBy("user_id").orderBy(F.desc("recommendation_score"), F.asc("candidate_app_id"))
        top20 = (eligible.withColumn("rank", F.row_number().over(rank_window))
                 .filter(F.col("rank") <= 20)
                 .select("user_id", "rank", "candidate_app_id", F.col("recommendation_score").alias("score"))
                 .persist(StorageLevel.MEMORY_AND_DISK))
        top20_rows = top20.count()
        top20.write.mode("errorifexists").parquet(str(output_dir / "variant_a_top20_parquet"))
        top20_check, top20_changes = compare_top20(top20, diag_top20)
        report["top20_equivalence"] = top20_check
        report["top20_ranked_rows"] = top20_rows
        if top20_check["top20_user_rank_rows_different"]:
            top20_changes.write.mode("errorifexists").parquet(str(output_dir / "top20_mismatch_rows_parquet"))
        if not top20_check["passed"]:
            raise ValueError(f"Exact Top-20 gate failed: {top20_check}")

        historical_saved = saved_recs.select(F.col("user_id").cast("string").alias("user_id"),
                                             F.col("rank").cast("int").alias("rank"),
                                             F.col("app_id").cast("long").alias("saved_app_id"))
        recreated = top20.select("user_id", "rank", F.col("candidate_app_id").cast("long").alias("variant_a_app_id"))
        historical_changes = historical_saved.join(recreated, ["user_id", "rank"], "full")
        historical_changes = historical_changes.filter(F.col("saved_app_id").isNull() | F.col("variant_a_app_id").isNull() | (F.col("saved_app_id") != F.col("variant_a_app_id")))
        historical_rows = historical_changes.count()
        historical_users = historical_changes.select("user_id").distinct().count()
        historical_changes.write.mode("errorifexists").parquet(str(output_dir / "historical_saved_vs_variant_a_substitutions_parquet"))
        report["historical_saved_reproducibility_limitation"] = {
            "saved_artifact_execution_manifest_verified": False,
            "substitution_rank_rows": historical_rows,
            "affected_users": historical_users,
            "expected_from_diagnostic_v4": {"rows": config["constants"]["expected_historical_substitution_rows"],
                                              "users": config["constants"]["expected_historical_affected_users"]},
            "interpretation": "reconstruction discrepancy only; historical provenance remains unverified",
        }
        if historical_rows != config["constants"]["expected_historical_substitution_rows"] or historical_users != config["constants"]["expected_historical_affected_users"]:
            raise ValueError(f"Historical substitution count changed from diagnostic v4: rows={historical_rows}, users={historical_users}")

        report["status"] = "COMPLETED"
        report["completed_utc"] = datetime.now(timezone.utc).isoformat()
        report["elapsed_seconds"] = round(time.perf_counter() - started, 3)
        report["limitations"] = [
            "Diagnostic v4 retained all-user candidate keys and Top-20 scores, but retained full candidate scores only for three affected users (893 eligible pairs). Exact score comparison covers those saved rows; full Top-20 score comparison covers all 50,000 users.",
            "No metadata features, Jaccard similarity, alpha tuning, recommendation metrics, or test relevance evaluation were run.",
            config["provenance"],
        ]
        write_json(report, output_dir / "equivalence_report.json")
        write_json(report, output_dir / "run_report.json")
        LOG.info("Variant A candidate-key, available-score, and Top-20 exact gates passed. No Stage A experiment was run.")
        print(json.dumps({"status": report["status"], "output_dir": str(output_dir),
                          "eligible_candidates": eligible_rows, "candidate_pair_equivalence": key_check,
                          "candidate_score_equivalence": score_check, "top20_equivalence": top20_check,
                          "historical_saved_substitutions": report["historical_saved_reproducibility_limitation"]}, indent=2))
    except Exception as exc:
        report["status"] = "FAILED"
        report["failure"] = f"{type(exc).__name__}: {exc}"
        report["elapsed_seconds"] = round(time.perf_counter() - started, 3)
        report["failed_utc"] = datetime.now(timezone.utc).isoformat()
        write_json(report, output_dir / "equivalence_report.json")
        write_json(report, output_dir / "run_report.json")
        LOG.exception("Exact-equivalence gate stopped: %s", exc)
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()



