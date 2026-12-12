"""Read-only reconstruction diagnostic; writes only below this new folder."""
from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import platform
import sys
import tempfile
import time
import ctypes
from datetime import datetime, timezone
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


OUT = Path(__file__).resolve().parent
ROOT = OUT.parents[3]
RESULTS = OUT / "results"
LOG = logging.getLogger("baseline_diagnostic")
KNOWN_OVERLAP = {"user_id": "76561197973222695", "app_id": 220}
TOP_NEIGHBORS = 50
SAMPLE_MODULUS = 39


def abs_path(value: str) -> Path:
    p = Path(value)
    return p if p.is_absolute() else ROOT / p


def short_win_path(path: Path) -> str:
    """Return an 8.3 path so Spark's Windows batch launcher handles spaces safely."""
    buf = ctypes.create_unicode_buffer(32768)
    length = ctypes.windll.kernel32.GetShortPathNameW(str(path), buf, len(buf))
    if not length or length >= len(buf):
        raise OSError(f"Could not obtain a short Windows path for {path}")
    return buf.value


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def file_manifest(path: Path) -> list[dict]:
    files = [path] if path.is_file() else sorted(p for p in path.rglob("*") if p.is_file())
    return [{"path": str(p), "bytes": p.stat().st_size, "mtime": datetime.fromtimestamp(p.stat().st_mtime).isoformat()} for p in files]


def write_json(obj: dict, path: Path) -> None:
    path.write_text(json.dumps(obj, indent=2, ensure_ascii=False, default=str), encoding="utf-8")


def configure_log() -> None:
    LOG.setLevel(logging.INFO)
    LOG.handlers.clear()
    fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
    for h in (logging.StreamHandler(sys.stdout), logging.FileHandler(RESULTS / "diagnostic.log", encoding="utf-8")):
        h.setFormatter(fmt)
        LOG.addHandler(h)


def normalize_reference_edges(df):
    return df.select(
        F.col("source_app_id").cast("long").alias("src_app_id"),
        F.col("candidate_app_id").cast("long").alias("dst_app_id"),
        F.col("shared_users").cast("long").alias("shared_users"),
        F.col("co_purchase_score").cast("double").alias("weight"),
        F.col("neighbor_rank").cast("int").alias("source_rank"),
    )


def normalize_graph_edges(df):
    return df.select(
        F.col("src_app_id").cast("long").alias("src_app_id"),
        F.col("dst_app_id").cast("long").alias("dst_app_id"),
        F.col("weight").cast("double").alias("weight"),
        F.col("source_rank").cast("int").alias("source_rank"),
    )


def compare_edges(reference, candidate, name: str) -> dict:
    ref_rows, got_rows = reference.count(), candidate.count()
    ref_dup = reference.groupBy("src_app_id", "dst_app_id").count().filter(F.col("count") != 1).count()
    got_dup = candidate.groupBy("src_app_id", "dst_app_id").count().filter(F.col("count") != 1).count()
    keys = ["src_app_id", "dst_app_id"]
    ref_only = reference.select(*keys).join(candidate.select(*keys), keys, "left_anti").count()
    got_only = candidate.select(*keys).join(reference.select(*keys), keys, "left_anti").count()
    joined = reference.alias("r").join(candidate.alias("c"), keys, "inner")
    weight_diffs = joined.filter(F.col("r.weight") != F.col("c.weight")).count()
    rank_diffs = joined.filter(F.col("r.source_rank") != F.col("c.source_rank")).count()
    shared_user_diffs = 0
    if "shared_users" in candidate.columns:
        shared_user_diffs = joined.filter(F.col("r.shared_users") != F.col("c.shared_users")).count()
    max_abs = joined.select(F.max(F.abs(F.col("r.weight") - F.col("c.weight"))).alias("m")).first()["m"] or 0.0
    passed = ref_rows == got_rows and not any([ref_dup, got_dup, ref_only, got_only, weight_diffs, rank_diffs, shared_user_diffs])
    result = {"variant": name, "reference_rows": ref_rows, "candidate_rows": got_rows, "reference_duplicate_pairs": ref_dup, "candidate_duplicate_pairs": got_dup, "reference_only_pairs": ref_only, "candidate_only_pairs": got_only, "shared_user_count_differences": shared_user_diffs, "weight_differences": weight_diffs, "max_absolute_weight_difference": float(max_abs), "neighbor_rank_differences": rank_diffs, "passed": passed}
    if not passed:
        raise RuntimeError(f"Regenerated edges failed exact comparison for {name}: {result}")
    return result


def build_original_edges(spark, train, partitions: int, label: str, run_dir: Path):
    """Diagnostic copy of the original script's edge-generation transformations."""
    spark.conf.set("spark.sql.shuffle.partitions", str(partitions))
    sampled = (
        train.filter(F.pmod(F.xxhash64("user_id"), F.lit(SAMPLE_MODULUS)) == 0)
        .select("user_id", "app_id").dropDuplicates(["user_id", "app_id"])
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    sample_interactions = sampled.count()
    sample_users = sampled.select("user_id").distinct().count()
    game_counts = sampled.groupBy("app_id").agg(F.count("*").alias("user_count"))
    a, b = sampled.alias("a"), sampled.alias("b")
    pairs = a.join(b, (F.col("a.user_id") == F.col("b.user_id")) & (F.col("a.app_id") < F.col("b.app_id")), "inner").select(F.col("a.app_id").alias("app_i"), F.col("b.app_id").alias("app_j"))
    pair_counts = pairs.groupBy("app_i", "app_j").agg(F.count("*").alias("shared_users"))
    counts_i = game_counts.select(F.col("app_id").alias("app_i"), F.col("user_count").alias("users_i"))
    counts_j = game_counts.select(F.col("app_id").alias("app_j"), F.col("user_count").alias("users_j"))
    scores = pair_counts.join(F.broadcast(counts_i), "app_i").join(F.broadcast(counts_j), "app_j").withColumn("co_purchase_score", F.col("shared_users") / (F.col("users_i") + F.col("users_j")))
    directed = scores.select(F.col("app_i").alias("source_app_id"), F.col("app_j").alias("candidate_app_id"), "shared_users", "co_purchase_score").unionByName(
        scores.select(F.col("app_j").alias("source_app_id"), F.col("app_i").alias("candidate_app_id"), "shared_users", "co_purchase_score"))
    win = Window.partitionBy("source_app_id").orderBy(F.desc("co_purchase_score"), F.asc("candidate_app_id"))
    top = directed.withColumn("neighbor_rank", F.row_number().over(win)).filter(F.col("neighbor_rank") <= TOP_NEIGHBORS).persist(StorageLevel.MEMORY_AND_DISK)
    edge_rows = top.count()
    top.write.mode("errorifexists").parquet(str(run_dir / "regenerated_edges_parquet"))
    stats = {"sample_users": sample_users, "sample_interactions": sample_interactions, "pair_rows_before_top50": pair_counts.count(), "directed_neighbor_edges": edge_rows, "shuffle_partitions": partitions}
    sampled.unpersist()
    return top, stats


def read_test_original(spark, path: Path):
    parts = F.split(F.col("value"), ",")
    pairs = (spark.read.text(str(path)).select(F.element_at(parts, 1).alias("user_id"), F.explode(F.slice(parts, 2, F.size(parts) - 1)).alias("app_id"))
             .withColumn("app_id", F.col("app_id").cast("int")).filter(F.col("user_id").isNotNull() & F.col("app_id").isNotNull()))
    overlap_count = pairs.filter((F.col("user_id") == KNOWN_OVERLAP["user_id"]) & (F.col("app_id") == KNOWN_OVERLAP["app_id"])).count()
    filtered = pairs.filter(~((F.col("user_id") == KNOWN_OVERLAP["user_id"]) & (F.col("app_id") == KNOWN_OVERLAP["app_id"])))
    return pairs.select("user_id", "app_id").cache(), filtered.select("user_id").distinct().cache(), {"raw_interactions": pairs.count(), "after_known_overlap_exclusion": filtered.count(), "users": filtered.select("user_id").distinct().count(), "overlap_rows": overlap_count}


def read_test_stage_a(spark, game_path: Path, time_path: Path):
    def keyed(path, colname):
        fields = F.split(F.col("value"), ",")
        return spark.read.text(str(path)).select(fields.alias("fields")).withColumn("user_id", F.element_at("fields", 1)).select("user_id", F.col("fields").alias(colname))
    g, t = keyed(game_path, "game_fields"), keyed(time_path, "time_fields")
    game_only = g.select("user_id").join(t.select("user_id"), "user_id", "left_anti").count()
    time_only = t.select("user_id").join(g.select("user_id"), "user_id", "left_anti").count()
    duplicates = g.groupBy("user_id").count().filter(F.col("count") != 1).count() + t.groupBy("user_id").count().filter(F.col("count") != 1).count()
    paired = g.join(t, "user_id", "inner")
    array_mismatch = paired.filter(F.size("game_fields") != F.size("time_fields")).count()
    interactions = paired.select("user_id", "game_fields", F.posexplode(F.slice("game_fields", 2, F.size("game_fields") - 1)).alias("pos", "app_text")).select("user_id", F.col("app_text").cast("long").alias("app_id"))
    return interactions.cache(), interactions.select("user_id").distinct().cache(), {"game_time_game_only_users": game_only, "game_time_only_users": time_only, "duplicate_user_lines": duplicates, "game_time_array_mismatches": array_mismatch, "users": interactions.select("user_id").distinct().count(), "pairs": interactions.count()}


def original_candidates(train, test_users, edges, variant_dir: Path):
    # Mirrors the original baseline's user_history construction and score aggregation.
    user_history = train.select("user_id", "app_id").join(test_users, "user_id", "inner").dropDuplicates(["user_id", "app_id"]).persist(StorageLevel.DISK_ONLY)
    e = edges.select(F.col("source_app_id").alias("src_app_id"), F.col("candidate_app_id").alias("dst_app_id"), F.col("co_purchase_score").alias("weight"))
    h = user_history.alias("h")
    n = e.alias("n")
    candidate_scores = h.join(n, F.col("h.app_id") == F.col("n.src_app_id"), "inner").select(F.col("h.user_id").alias("user_id"), F.col("n.dst_app_id").alias("candidate_app_id"), F.col("n.weight").alias("score"))
    grouped = candidate_scores.groupBy("user_id", "candidate_app_id").agg(F.sum("score").alias("recommendation_score")).persist(StorageLevel.DISK_ONLY)
    seen = user_history.select("user_id", F.col("app_id").alias("candidate_app_id")).dropDuplicates()
    eligible = grouped.join(seen, ["user_id", "candidate_app_id"], "left_anti").persist(StorageLevel.DISK_ONLY)
    return user_history, grouped, eligible


def stage_a_candidates(train, test_users, edges):
    # Diagnostic copy of Stage A's preflight baseline path; context is zero and no Stage A work runs.
    history_pairs = train.select(F.col("user_id").cast("string").alias("user_id"), F.col("app_id").cast("long").alias("app_id")).dropDuplicates(["user_id", "app_id"])
    user_history = history_pairs.join(test_users, "user_id", "inner").persist(StorageLevel.DISK_ONLY)
    e = edges.select(F.col("src_app_id").cast("long").alias("src_app_id"), F.col("dst_app_id").cast("long").alias("dst_app_id"), F.col("weight").cast("double").alias("weight"), F.col("source_rank").cast("int").alias("source_rank"), F.lit(0.0).alias("metadata_jaccard"), F.lit(False).alias("has_source_metadata"), F.lit(False).alias("has_destination_metadata"))
    h, n = user_history.alias("h"), e.alias("e")
    joined = h.join(n, F.col("h.app_id") == F.col("e.src_app_id"), "inner")
    scores = joined.groupBy(F.col("h.user_id").alias("user_id"), F.col("e.dst_app_id").alias("candidate_app_id")).agg(
        F.sum(F.col("e.weight")).alias("baseline_score"),
        F.sum(F.col("e.weight") * F.col("e.metadata_jaccard")).alias("context_contribution"),
        F.sum((F.col("e.has_source_metadata") & F.col("e.has_destination_metadata")).cast("long")).alias("metadata_covered_history_edges"),
        F.sum((F.col("e.metadata_jaccard") > 0).cast("long")).alias("positive_similarity_history_edges"),
    ).persist(StorageLevel.DISK_ONLY)
    seen = user_history.select("user_id", F.col("app_id").alias("candidate_app_id")).distinct()
    eligible = scores.join(seen, ["user_id", "candidate_app_id"], "left_anti").persist(StorageLevel.DISK_ONLY)
    # For comparison, expose the baseline score under a common name.
    common_scores = eligible.select("user_id", "candidate_app_id", F.col("baseline_score").alias("recommendation_score")).persist(StorageLevel.DISK_ONLY)
    return user_history, scores.select("user_id", "candidate_app_id", F.col("baseline_score").alias("recommendation_score")), common_scores


def materialize_variant(spark, name, edges, train, users, output_dir: Path, is_stage_a: bool = False):
    t0 = time.perf_counter()
    if is_stage_a:
        history, before_seen, eligible = stage_a_candidates(train, users, edges)
        before_name = "stage_a_pre_seen"
        score_col = "recommendation_score"
    else:
        history, before_seen, eligible = original_candidates(train, users, edges, output_dir)
        before_name = "original_pre_seen"
        score_col = "recommendation_score"
    hist_rows = history.count()
    before_rows = before_seen.count()
    eligible_rows = eligible.count()
    win = Window.partitionBy("user_id").orderBy(F.desc(score_col), F.asc("candidate_app_id"))
    ranked25 = eligible.withColumn("rank", F.row_number().over(win)).filter(F.col("rank") <= 25).select("user_id", "rank", "candidate_app_id", F.col(score_col).alias("recommendation_score")).persist(StorageLevel.DISK_ONLY)
    ranked_rows = ranked25.count()
    vdir = output_dir / name
    vdir.mkdir(parents=True, exist_ok=True)
    ranked25.write.mode("errorifexists").parquet(str(vdir / "top25_ranked_parquet"))
    ranked25.filter(F.col("rank") <= 20).write.mode("errorifexists").parquet(str(vdir / "top20_ranked_parquet"))
    history.select("user_id", "app_id").distinct().write.mode("errorifexists").parquet(str(vdir / "history_pairs_parquet"))
    before_seen.select("user_id", "candidate_app_id").distinct().write.mode("errorifexists").parquet(str(vdir / "candidate_pairs_before_seen_parquet"))
    eligible.select("user_id", "candidate_app_id").distinct().write.mode("errorifexists").parquet(str(vdir / "candidate_pairs_after_seen_parquet"))
    report = {"variant": name, "history_interactions": hist_rows, "pre_seen_candidate_pairs": before_rows, "seen_filtered_candidate_pairs": eligible_rows, "ranked_top25_rows": ranked_rows, "users_with_ranked_rows": ranked25.select("user_id").distinct().count(), "execution_seconds": round(time.perf_counter()-t0, 3), "score_schema": eligible.schema.simpleString(), "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions")}
    return {"name": name, "history": history, "before": before_seen, "eligible": eligible, "ranked": ranked25, "report": report, "dir": vdir}


def compare_pair_sets(a, b, keycols, label):
    left = a.select(*keycols).distinct()
    right = b.select(*keycols).distinct()
    a_only = left.join(right, keycols, "left_anti").count()
    b_only = right.join(left, keycols, "left_anti").count()
    return {"comparison": label, "left_rows": left.count(), "right_rows": right.count(), "left_only": a_only, "right_only": b_only, "exact_match": a_only == 0 and b_only == 0}


def compare_scores(a, b, label):
    keys = ["user_id", "candidate_app_id"]
    x = a.select(*keys, F.col("recommendation_score").alias("score_a"))
    y = b.select(*keys, F.col("recommendation_score").alias("score_b"))
    both = x.join(y, keys, "inner")
    diff = both.filter(F.col("score_a") != F.col("score_b"))
    max_abs = both.select(F.max(F.abs(F.col("score_a")-F.col("score_b"))).alias("m")).first()["m"] or 0.0
    return {"comparison": label, "common_pairs": both.count(), "exact_score_differences": diff.count(), "max_absolute_score_difference": float(max_abs)}


def mismatch_details(ranked25, saved, variant_dir: Path, variant: str):
    saved20 = saved.select(F.col("user_id").cast("string").alias("user_id"), F.col("rank").cast("int").alias("rank"), F.col("app_id").cast("long").alias("saved_app_id"), F.col("recommendation_score").cast("double").alias("saved_score"))
    current20 = ranked25.filter(F.col("rank") <= 20).select("user_id", F.col("rank").cast("int").alias("rank"), F.col("candidate_app_id").cast("long").alias("regenerated_app_id"), F.col("recommendation_score").cast("double").alias("regenerated_score"))
    joined = saved20.alias("s").join(current20.alias("c"), ["user_id", "rank"], "full")
    detail = joined.filter(F.col("saved_app_id").isNull() | F.col("regenerated_app_id").isNull() | (F.col("saved_app_id") != F.col("regenerated_app_id")))
    detail = detail.withColumn("score_delta_regenerated_minus_saved", F.col("regenerated_score")-F.col("saved_score"))
    count = detail.count()
    users = detail.select("user_id").distinct().count()
    detail.write.mode("errorifexists").parquet(str(variant_dir / "saved_vs_regenerated_mismatches_parquet"))
    rows = [r.asDict(recursive=True) for r in detail.orderBy("user_id", "rank").collect()]
    return detail, {"variant": variant, "mismatched_user_rank_rows": count, "affected_users": users, "mismatch_rows": rows}


def main():
    if RESULTS.exists():
        raise FileExistsError(f"Refusing to overwrite diagnostic results: {RESULTS}")
    RESULTS.mkdir(parents=True)
    configure_log()
    # Keep Spark's Windows launcher files in this isolated diagnostic run.
    # The host-provided TEMP path can be ephemeral between tool invocations.
    launcher_temp = RESULTS / "launcher_temp"
    launcher_temp.mkdir(parents=True, exist_ok=False)
    launcher_temp_short = short_win_path(launcher_temp)
    venv_spark_home = Path(sys.executable).parents[1] / "Lib" / "site-packages" / "pyspark"
    os.environ["SPARK_HOME"] = short_win_path(venv_spark_home)
    os.environ["TEMP"] = launcher_temp_short
    os.environ["TMP"] = launcher_temp_short
    tempfile.tempdir = launcher_temp_short
    cfg = json.loads((OUT / "diagnostic_config.json").read_text(encoding="utf-8"))
    paths = {k: abs_path(v) for k, v in cfg["paths"].items() if k not in ("original_script", "stage_a_script")}
    original_script = abs_path(cfg["paths"]["original_script"])
    stage_a_script = abs_path(cfg["paths"]["stage_a_script"])
    spark = (SparkSession.builder.appName("SteamSharedAudienceBaseline")
             .master("local[2]").config("spark.driver.memory", "4g")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.sql.adaptive.enabled", "true").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    report = {
        "status": "RUNNING",
        "provenance_limitation": "The historical saved recommendation artifact has no verified execution manifest. The top-level paths below are an approved assumption for this new reconstruction only and do not establish historical provenance.",
        "created_utc": datetime.now(timezone.utc).isoformat(),
        "diagnostic_script_sha256": digest(Path(__file__).resolve()),
        "source_script_sha256": {"original_baseline": digest(original_script), "stage_a": digest(stage_a_script)},
        "inputs": {k: str(v) for k,v in paths.items()},
        "input_file_manifest": {k: file_manifest(paths[k]) for k in ("l1", "test_game", "test_time", "saved_edges", "saved_recommendations", "stage_a_directed_graph_edges")},
        "runtime": {"python": sys.version.split()[0], "spark_version": spark.version, "master": "local[2]", "driver_memory": "4g", "adaptive_enabled": spark.conf.get("spark.sql.adaptive.enabled"), "shuffle_partitions_A": 8, "shuffle_partitions_B_C": 16, "java_home": os.environ.get("JAVA_HOME"), "spark_home": os.environ.get("SPARK_HOME"), "temp_directory": launcher_temp_short, "os": platform.platform()},
        "variants": {},
    }
    try:
        l1_schema = spark.read.parquet(str(paths["l1"])).schema.simpleString()
        train = spark.read.parquet(str(paths["l1"]))
        report["input_counts"] = {
            "l1_rows": train.count(),
            "l1_distinct_users": train.select("user_id").distinct().count(),
            "l1_distinct_games": train.select("app_id").distinct().count(),
        }
        test_raw, original_users, test_info = read_test_original(spark, paths["test_game"])
        stage_a_test, stage_a_users, stagea_test_info = read_test_stage_a(spark, paths["test_game"], paths["test_time"])
        user_compare = compare_pair_sets(original_users, stage_a_users, ["user_id"], "original vs Stage A test user sets")
        pair_compare = compare_pair_sets(test_raw, stage_a_test.select("user_id", F.col("app_id").cast("int").alias("app_id")), ["user_id", "app_id"], "original vs Stage A parsed raw test pairs")
        report["input_schemas"] = {"l1": l1_schema, "saved_edges": spark.read.parquet(str(paths["saved_edges"])).schema.simpleString(), "saved_recommendations": spark.read.parquet(str(paths["saved_recommendations"])).schema.simpleString(), "graph_edges": spark.read.parquet(str(paths["stage_a_directed_graph_edges"])).schema.simpleString()}
        report["test_split_comparison"] = {"original_parser": test_info, "stage_a_parser": stagea_test_info, "user_set": user_compare, "pair_set": pair_compare}
        if not user_compare["exact_match"] or not pair_compare["exact_match"] or stagea_test_info["game_time_array_mismatches"] or stagea_test_info["duplicate_user_lines"]:
            raise RuntimeError("Original and Stage A test parsers do not produce identical keyed data; stop before comparison")
        reference_raw = spark.read.parquet(str(paths["saved_edges"]))
        reference = normalize_reference_edges(reference_raw).cache()
        graph_edges_raw = spark.read.parquet(str(paths["stage_a_directed_graph_edges"]))
        graph_edges = normalize_graph_edges(graph_edges_raw)
        c_graph_check = compare_edges(reference, graph_edges, "C configured directed graph vs saved shared-audience edges")
        report["stage_a_graph_edge_check"] = c_graph_check
        if not c_graph_check["passed"]:
            raise RuntimeError("Stage A configured directed graph differs from saved edge table; stop before variants")
        saved_recs = spark.read.parquet(str(paths["saved_recommendations"]))
        report["saved_baseline"] = {"rows": saved_recs.count(), "users": saved_recs.select("user_id").distinct().count(), "rank_counts": [r.asDict() for r in saved_recs.groupBy("rank").count().orderBy("rank").collect()], "path_assumption": "top-level saved recommendation output; historical generation manifest absent"}

        variants = []
        for name, partitions in (("A_original_8", 8), ("B_original_16", 16)):
            LOG.info("Starting %s with shuffle partitions=%s", name, partitions)
            spark.conf.set("spark.sql.shuffle.partitions", str(partitions))
            vdir = RESULTS / name
            vdir.mkdir(parents=True, exist_ok=False)
            t0 = time.perf_counter()
            original_edges, edge_stats = build_original_edges(spark, train, partitions, name, vdir)
            edge_norm = normalize_reference_edges(original_edges)
            edge_check = compare_edges(reference, edge_norm, name)
            edge_stats["edge_generation_seconds"] = round(time.perf_counter()-t0, 3)
            edge_stats["exact_saved_edge_equivalence"] = edge_check
            report["variants"][name] = {"edge_generation": edge_stats}
            write_json(report, RESULTS / "diagnostic_report.json")
            LOG.info("%s edge equivalence passed; edges=%s, sampled_interactions=%s", name, edge_stats["directed_neighbor_edges"], edge_stats["sample_interactions"])
            user_history, before, eligible = original_candidates(train, original_users, original_edges, vdir)
            # Cast edge IDs to long for key-based set comparisons, without changing values or scores.
            eligible_common = eligible.select("user_id", F.col("candidate_app_id").cast("long").alias("candidate_app_id"), F.col("recommendation_score").cast("double").alias("recommendation_score")).persist(StorageLevel.DISK_ONLY)
            before_common = before.select("user_id", F.col("candidate_app_id").cast("long").alias("candidate_app_id")).persist(StorageLevel.DISK_ONLY)
            variant_result = materialize_variant_from_frames(spark, name, user_history, before_common, eligible_common, original_edges, original_users, vdir, "recommendation_score")
            report["variants"][name].update(variant_result["report"])
            variants.append(variant_result)
            original_edges.unpersist()
            user_history.unpersist()
            before.unpersist()
            eligible.unpersist()
            LOG.info("Finished %s scoring", name)

        # C uses exactly the Stage A preflight graph-edge input and aggregation path.
        name, partitions = "C_stage_a_preflight_16", 16
        LOG.info("Starting %s with shuffle partitions=%s", name, partitions)
        spark.conf.set("spark.sql.shuffle.partitions", str(partitions))
        cdir = RESULTS / name
        cdir.mkdir(parents=True, exist_ok=False)
        t0 = time.perf_counter()
        stage_history, stage_before, stage_eligible = stage_a_candidates(train, original_users, graph_edges_raw)
        # Stage A returns pre-filter score rows and filtered common-score rows.
        stage_before_common = stage_before.select("user_id", F.col("candidate_app_id").cast("long").alias("candidate_app_id")).persist(StorageLevel.DISK_ONLY)
        stage_eligible_common = stage_eligible.select("user_id", F.col("candidate_app_id").cast("long").alias("candidate_app_id"), F.col("recommendation_score").cast("double").alias("recommendation_score")).persist(StorageLevel.DISK_ONLY)
        c_result = materialize_variant_from_frames(spark, name, stage_history, stage_before_common, stage_eligible_common, graph_edges_raw, original_users, cdir, "recommendation_score")
        c_result["report"]["execution_seconds"] = round(time.perf_counter()-t0, 3)
        c_result["report"]["shuffle_partitions"] = spark.conf.get("spark.sql.shuffle.partitions")
        report["variants"][name] = c_result["report"]
        variants.append(c_result)
        report["stage_a_candidate_transform"] = "L1 user/app cast and distinct, user join, one groupBy with baseline plus three auxiliary sums (context is literal zero), left-anti seen filter. No metadata construction or alpha work."

        # Cross-variant exact history, candidate-key, score, and saved-output checks.
        comparisons = {"histories": [], "candidate_pairs_before_seen": [], "candidate_pairs_after_seen": [], "scores_after_seen": []}
        for other in variants[1:]:
            comparisons["histories"].append(compare_pair_sets(variants[0]["history"], other["history"], ["user_id", "app_id"], f"{variants[0]['name']} vs {other['name']} histories"))
            comparisons["candidate_pairs_before_seen"].append(compare_pair_sets(variants[0]["before"], other["before"], ["user_id", "candidate_app_id"], f"{variants[0]['name']} vs {other['name']} pre-seen candidates"))
            comparisons["candidate_pairs_after_seen"].append(compare_pair_sets(variants[0]["eligible"], other["eligible"], ["user_id", "candidate_app_id"], f"{variants[0]['name']} vs {other['name']} filtered candidates"))
            comparisons["scores_after_seen"].append(compare_scores(variants[0]["eligible"], other["eligible"], f"{variants[0]['name']} vs {other['name']} candidate scores"))
        report["cross_variant_comparisons"] = comparisons
        required_exact_sets = comparisons["histories"] + comparisons["candidate_pairs_before_seen"] + comparisons["candidate_pairs_after_seen"]
        if any(not comparison["exact_match"] for comparison in required_exact_sets):
            raise RuntimeError("Variants do not share identical histories/candidate sets; stop before saved-output diagnosis")
        mismatch_reports = []
        for v in variants:
            _, detail = mismatch_details(v["ranked"], saved_recs, v["dir"], v["name"])
            mismatch_reports.append(detail)
        report["saved_recommendation_comparison"] = mismatch_reports

        # Save all candidates only for users whose Top-20 changed.
        for v, summary in zip(variants, mismatch_reports):
            # Per-user candidate counts include test users with zero candidates.
            vusers = original_users
            before_counts = v["before"].groupBy("user_id").agg(F.countDistinct("candidate_app_id").alias("pre_seen_candidate_count"))
            eligible_counts = v["eligible"].groupBy("user_id").agg(F.countDistinct("candidate_app_id").alias("filtered_candidate_count"))
            per_user_counts = (vusers.join(before_counts, "user_id", "left")
                               .join(eligible_counts, "user_id", "left")
                               .fillna({"pre_seen_candidate_count": 0, "filtered_candidate_count": 0}))
            per_user_counts.write.mode("errorifexists").parquet(str(v["dir"] / "per_user_candidate_counts_parquet"))
            summary["per_user_candidate_counts_path"] = str(v["dir"] / "per_user_candidate_counts_parquet")
            users_bad = v["ranked"].sparkSession.createDataFrame([(x,) for x in sorted({r["user_id"] for r in summary["mismatch_rows"]})], "user_id string") if summary["affected_users"] else None
            if users_bad is not None:
                v["eligible"].join(users_bad, "user_id", "inner").write.mode("errorifexists").parquet(str(v["dir"] / "all_candidate_scores_for_mismatched_users_parquet"))
            top25 = spark.read.parquet(str(v["dir"] / "top25_ranked_parquet"))
            mismatch_user_ids = [x["user_id"] for x in summary["mismatch_rows"]]
            if mismatch_user_ids:
                uframe = spark.createDataFrame([(x,) for x in sorted(set(mismatch_user_ids))], "user_id string")
                r20 = top25.filter(F.col("rank") == 20).join(uframe, "user_id").select("user_id", F.col("recommendation_score").alias("rank20_score"))
                r21 = top25.filter(F.col("rank") == 21).join(uframe, "user_id").select("user_id", F.col("recommendation_score").alias("rank21_score"))
                margins = r20.join(r21, "user_id", "left").withColumn("rank20_minus_rank21_margin", F.col("rank20_score")-F.col("rank21_score"))
                saved_rank20 = saved_recs.filter(F.col("rank") == 20).select(F.col("user_id").cast("string").alias("user_id"), F.col("recommendation_score").cast("double").alias("saved_rank20_score"))
                margins = margins.join(saved_rank20, "user_id", "left")
                margins.write.mode("errorifexists").parquet(str(v["dir"] / "cutoff_margins_for_mismatched_users_parquet"))
                summary["cutoff_margins"] = [x.asDict() for x in margins.orderBy("user_id").collect()]
            else:
                summary["cutoff_margins"] = []
        report["saved_recommendation_comparison"] = mismatch_reports
        report["status"] = "COMPLETED"
        report["finished_utc"] = datetime.now(timezone.utc).isoformat()
        report["interpretation"] = "Reconstruction consistency only. The historical saved recommendation artifact has no verified execution manifest."
        write_json(report, RESULTS / "diagnostic_report.json")
        LOG.info("Diagnostic variants completed; no recommendation metrics were evaluated.")
    except Exception as exc:
        report["status"] = "STOPPED_OR_FAILED"
        report["failure"] = f"{type(exc).__name__}: {exc}"
        report["finished_utc"] = datetime.now(timezone.utc).isoformat()
        write_json(report, RESULTS / "diagnostic_report.json")
        LOG.exception("Diagnostic stopped: %s", exc)
        raise
    finally:
        spark.stop()


def materialize_variant_from_frames(spark, name, history, before, eligible, edges, users, variant_dir, score_col):
    started = time.perf_counter()
    hist = history.select("user_id", "app_id").distinct() if "app_id" in history.columns else history.select("user_id", "app_id").distinct()
    hist.write.mode("errorifexists").parquet(str(variant_dir / "history_pairs_parquet"))
    before.select("user_id", "candidate_app_id").distinct().write.mode("errorifexists").parquet(str(variant_dir / "candidate_pairs_before_seen_parquet"))
    eligible.select("user_id", "candidate_app_id").distinct().write.mode("errorifexists").parquet(str(variant_dir / "candidate_pairs_after_seen_parquet"))
    win = Window.partitionBy("user_id").orderBy(F.desc(score_col), F.asc("candidate_app_id"))
    ranked = eligible.withColumn("rank", F.row_number().over(win)).filter(F.col("rank") <= 25).select("user_id", "rank", "candidate_app_id", F.col(score_col).alias("recommendation_score")).persist(StorageLevel.DISK_ONLY)
    rows25 = ranked.count()
    ranked.write.mode("errorifexists").parquet(str(variant_dir / "top25_ranked_parquet"))
    ranked.filter(F.col("rank") <= 20).write.mode("errorifexists").parquet(str(variant_dir / "top20_ranked_parquet"))
    report = {"history_rows": hist.count(), "distinct_history_users": hist.select("user_id").distinct().count(), "pre_seen_candidate_pairs": before.count(), "seen_filtered_candidate_pairs": eligible.count(), "ranked_top25_rows": rows25, "ranked_users": ranked.select("user_id").distinct().count(), "execution_seconds": round(time.perf_counter()-started, 3)}
    return {"name": name, "history": hist, "before": before, "eligible": eligible, "ranked": ranked, "report": report, "dir": variant_dir}


if __name__ == "__main__":
    main()
