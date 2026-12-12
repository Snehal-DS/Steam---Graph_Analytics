"""Build Graph 2 from Student A's verified shared-audience edge output.

The source-column names are deliberately configurable. The script refuses to
infer a schema or invent reverse edges unless the configuration explicitly
allows them after validation.
"""

from __future__ import annotations

import argparse
import logging

from pyspark.sql import functions as F

from project_utils import (
    configure_logging,
    ensure_output_is_new,
    load_config,
    resolve_project_path,
    save_json_report,
    start_spark,
)


def main() -> None:
    parser = argparse.ArgumentParser(description="Build the behavioural game-game GraphFrame inputs.")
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
        if not edge_path.exists():
            raise FileNotFoundError(f"Student A shared-audience Parquet not found: {edge_path}")
        if not l2_path.exists():
            raise FileNotFoundError(f"L2 metadata Parquet not found: {l2_path}")

        raw_edges = spark.read.parquet(str(edge_path))
        src_col = columns.get("edge_src", "").strip()
        dst_col = columns.get("edge_dst", "").strip()
        weight_col = columns.get("edge_weight", "").strip()
        missing_map = [role for role, name in [("source", src_col), ("destination", dst_col), ("weight", weight_col)] if not name]
        invalid_map = [name for name in [src_col, dst_col, weight_col] if name and name not in raw_edges.columns]
        if missing_map or invalid_map:
            raise ValueError(
                "Shared-audience column mapping is incomplete. Read the inspection report, then set "
                f"columns.edge_src, edge_dst and edge_weight. Missing roles={missing_map}; invalid columns={invalid_map}; "
                f"available columns={raw_edges.columns}"
            )

        # Values are game AppIDs in Student A's Equation-1 relationship table.
        edges = raw_edges.select(
            F.col(src_col).cast("long").alias("src_app_id"),
            F.col(dst_col).cast("long").alias("dst_app_id"),
            F.col(weight_col).cast("double").alias("weight"),
        ).withColumn(
            "src", F.concat(F.lit("game:"), F.col("src_app_id").cast("string"))
        ).withColumn(
            "dst", F.concat(F.lit("game:"), F.col("dst_app_id").cast("string"))
        )
        if columns.get("edge_rank", "").strip() and columns["edge_rank"] in raw_edges.columns:
            edges = edges.withColumn("source_rank", F.col(columns["edge_rank"]).cast("integer"))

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
            raise ValueError(
                f"Found {invalid_rows:,} rows with invalid endpoints or weights outside [{min_weight}, {max_weight}]."
            )

        duplicate_directed_pairs = edges.groupBy("src", "dst").count().filter(F.col("count") > 1).count()
        if duplicate_directed_pairs:
            raise ValueError(
                f"Found {duplicate_directed_pairs:,} duplicate directed pairs. Review/aggregate them before graph construction."
            )

        unique_pairs = edges.select("src", "dst").distinct()
        reverse_pairs = unique_pairs.select(F.col("dst").alias("src"), F.col("src").alias("dst"))
        missing_reverse = unique_pairs.join(reverse_pairs, ["src", "dst"], "left_anti").count()
        add_reverse = bool(config.get("graph", {}).get("add_reverse_edges", False))
        if missing_reverse and add_reverse:
            reversed_edges = edges.select(
                F.col("dst").alias("src"),
                F.col("src").alias("dst"),
                F.col("dst_app_id").alias("src_app_id"),
                F.col("src_app_id").alias("dst_app_id"),
                "weight",
                *(["source_rank"] if "source_rank" in edges.columns else []),
            )
            edges = edges.unionByName(reversed_edges).dropDuplicates(["src", "dst"])
        elif missing_reverse:
            logging.warning(
                "%s directed relationships lack reverse edges. Keeping the graph directed because "
                "graph.add_reverse_edges=false.", missing_reverse
            )

        l2 = spark.read.parquet(str(l2_path)).select(
            F.col(columns["l2_app_id"]).cast("long").alias("app_id"),
            F.col(columns["l2_name"]).cast("string").alias("label"),
        ).dropDuplicates(["app_id"])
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

        vertex_ids = vertices.select("id").distinct()
        missing_src = edges.select("src").distinct().join(vertex_ids, F.col("src") == F.col("id"), "left_anti").count()
        missing_dst = edges.select("dst").distinct().join(vertex_ids, F.col("dst") == F.col("id"), "left_anti").count()
        if missing_src or missing_dst:
            raise ValueError(f"Graph endpoints are missing from vertices: src={missing_src}, dst={missing_dst}")

        output_dir = resolve_project_path(config, "graph_output_root") / args.output_name
        ensure_output_is_new(output_dir)
        vertices.write.mode("errorifexists").parquet(str(output_dir / "vertices_parquet"))
        edges.select("src", "dst", "weight", "src_app_id", "dst_app_id", *(["source_rank"] if "source_rank" in edges.columns else [])).write.mode("errorifexists").parquet(str(output_dir / "edges_parquet"))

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
            "column_mapping": {"source": src_col, "destination": dst_col, "weight": weight_col},
            "source_columns": raw_edges.columns,
            "edge_summary": summary,
            "vertex_count": vertices.count(),
            "missing_reverse_pairs_before_optional_reversal": missing_reverse,
            "duplicate_directed_pairs": duplicate_directed_pairs,
            "reverse_edges_added": bool(missing_reverse and add_reverse),
            "directedness_warning": "Verify the source graph's intended direction before interpreting in-degree or PageRank.",
            "method": "Reuse Student A's sampled Equation-1 shared-audience pairs; no all-pairs rebuild from L1 was performed.",
        }
        save_json_report(report, output_dir / "behavioral_graph_build_report.json")
        logging.info("Behavioural graph saved to %s", output_dir)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
