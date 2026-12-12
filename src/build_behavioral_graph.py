"""Build Graph 2A (directed) or Graph 2B (reciprocal) from shared-audience game pairs.

Fixes Student B's starter bug where edge_rank was referenced after .select()
dropped it, and adds an explicit is_reverse_synthesized flag when creating
the reciprocal variant so original vs. symmetrized edges remain distinguishable.
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

from pyspark.sql import functions as F

BASE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BASE / "data" / "processed" / "Student_B_Graph_Analytics" / "src"))

from project_utils import (
    configure_logging,
    ensure_output_is_new,
    load_config,
    resolve_project_path,
    save_json_report,
    start_spark,
)


def main() -> None:
    parser = argparse.ArgumentParser(description="Build behavioural game-game GraphFrame inputs.")
    parser.add_argument("--config", default="config/project_config.json")
    parser.add_argument("--output-name", default="behavioral_graph_v1")
    args = parser.parse_args()

    configure_logging()
    config = load_config(args.config)
    spark = start_spark(config, include_graphframes=False)

    try:
        columns = config["columns"]
        edge_path = resolve_project_path(config, "shared_pairs_parquet")
        l2_path = resolve_project_path(config, "l2_parquet")
        raw_edges = spark.read.parquet(str(edge_path))

        src_col = columns["edge_src"].strip()
        dst_col = columns["edge_dst"].strip()
        weight_col = columns["edge_weight"].strip()
        rank_col = columns.get("edge_rank", "").strip()

        select_exprs = [
            F.col(src_col).cast("long").alias("src_app_id"),
            F.col(dst_col).cast("long").alias("dst_app_id"),
            F.col(weight_col).cast("double").alias("weight"),
        ]
        if rank_col and rank_col in raw_edges.columns:
            select_exprs.append(F.col(rank_col).cast("integer").alias("source_rank"))

        edges = (
            raw_edges.select(*select_exprs)
            .withColumn("src", F.concat(F.lit("game:"), F.col("src_app_id").cast("string")))
            .withColumn("dst", F.concat(F.lit("game:"), F.col("dst_app_id").cast("string")))
            .withColumn("is_reverse_synthesized", F.lit(False))
        )

        graph_settings = config.get("graph", {})
        min_weight = float(graph_settings.get("expected_weight_min", 0.0))
        max_weight = float(graph_settings.get("expected_weight_max", 0.5))
        invalid_rows = edges.filter(
            F.col("src_app_id").isNull()
            | F.col("dst_app_id").isNull()
            | F.col("weight").isNull()
            | F.isnan("weight")
            | (F.abs(F.col("weight")) == F.lit(float("inf")))
            | (F.col("weight") < F.lit(min_weight))
            | (F.col("weight") > F.lit(max_weight))
        ).count()
        if invalid_rows:
            raise ValueError(f"Found {invalid_rows:,} invalid endpoints or out-of-range weights.")

        duplicate_directed = edges.groupBy("src", "dst").count().filter(F.col("count") > 1).count()
        if duplicate_directed:
            raise ValueError(f"Found {duplicate_directed:,} duplicate directed pairs.")

        unique_pairs = edges.select("src", "dst").distinct()
        reverse_pairs = unique_pairs.select(F.col("dst").alias("src"), F.col("src").alias("dst"))
        missing_reverse_df = unique_pairs.join(reverse_pairs, ["src", "dst"], "left_anti")
        missing_reverse = missing_reverse_df.count()

        add_reverse = bool(graph_settings.get("add_reverse_edges", False))
        if missing_reverse and add_reverse:
            # Synthesize only missing reverse edges so original source_rank is preserved on existing edges.
            edges_to_reverse = edges.join(missing_reverse_df, ["src", "dst"], "inner")
            reversed_edges = edges_to_reverse.select(
                F.col("dst").alias("src"),
                F.col("src").alias("dst"),
                F.col("dst_app_id").alias("src_app_id"),
                F.col("src_app_id").alias("dst_app_id"),
                "weight",
                *( [F.lit(None).cast("integer").alias("source_rank")] if "source_rank" in edges.columns else [] ),
                F.lit(True).alias("is_reverse_synthesized"),
            )
            edges = edges.unionByName(reversed_edges)
        elif missing_reverse:
            logging.warning(
                "%s directed edges lack reverse edges; keeping directed graph (add_reverse_edges=false).",
                missing_reverse,
            )

        l2 = (
            spark.read.parquet(str(l2_path))
            .select(F.col(columns["l2_app_id"]).cast("long").alias("app_id"), F.col(columns["l2_name"]).cast("string").alias("label"))
            .dropDuplicates(["app_id"])
        )
        endpoint_ids = (
            edges.select(F.col("src_app_id").alias("app_id"))
            .unionByName(edges.select(F.col("dst_app_id").alias("app_id")))
            .distinct()
        )
        vertices = endpoint_ids.join(l2, "app_id", "left").select(
            F.concat(F.lit("game:"), F.col("app_id").cast("string")).alias("id"),
            F.lit("game").alias("vertex_type"),
            F.col("label"),
            F.col("app_id"),
        )

        output_dir = resolve_project_path(config, "graph_output_root") / args.output_name
        ensure_output_is_new(output_dir)

        out_cols = ["src", "dst", "weight", "src_app_id", "dst_app_id", "is_reverse_synthesized"]
        if "source_rank" in edges.columns:
            out_cols.append("source_rank")

        vertices.write.mode("errorifexists").parquet(str(output_dir / "vertices_parquet"))
        edges.select(*out_cols).write.mode("errorifexists").parquet(str(output_dir / "edges_parquet"))

        summary = edges.agg(
            F.count("*").alias("edge_rows"),
            F.countDistinct("src", "dst").alias("distinct_directed_pairs"),
            F.min("weight").alias("min_weight"),
            F.max("weight").alias("max_weight"),
            F.avg("weight").alias("mean_weight"),
        ).first().asDict()
        report = {
            "status": "BUILT",
            "source": str(edge_path),
            "output": str(output_dir),
            "add_reverse_edges": add_reverse,
            "vertex_count": vertices.count(),
            "edge_summary": summary,
            "missing_reverse_pairs_before_reversal": missing_reverse,
            "reverse_edges_added": bool(missing_reverse and add_reverse),
            "synthesized_reverse_edge_count": int(missing_reverse if add_reverse else 0),
        }
        save_json_report(report, output_dir / "behavioral_graph_build_report.json")
        save_json_report(report, resolve_project_path(config, "report_output_root") / f"{args.output_name}_build_report.json")
        logging.info("Built %s: vertices=%s edges=%s", args.output_name, report["vertex_count"], summary["edge_rows"])
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
