"""Build Graph 1 (metadata_graph_v1): games connected to genres and publishers.

Fixes Spark 4.2 generator expression handling by exploding array columns before
casting/trimming entity values (avoiding CAST wrapping explode_outer).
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


def explode_entity(metadata, app_col: str, array_col: str):
    """Explode an array<string> metadata column into normalized entity rows."""
    return (
        metadata.select(
            F.col(app_col).cast("long").alias("app_id"),
            F.explode_outer(F.col(array_col)).alias("raw_entity"),
        )
        .withColumn("entity_value", F.trim(F.col("raw_entity").cast("string")))
        .filter(F.col("app_id").isNotNull() & F.col("entity_value").isNotNull() & (F.length("entity_value") > 0))
        .withColumn("entity_key", F.lower(F.col("entity_value")))
        .withColumn("entity_id", F.sha2(F.col("entity_key"), 256))
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Build the L2 game-genre-publisher metadata graph.")
    parser.add_argument("--config", default="config/project_config.json")
    parser.add_argument("--output-name", default="metadata_graph_v1")
    args = parser.parse_args()

    configure_logging()
    config = load_config(args.config)
    spark = start_spark(config, include_graphframes=False)

    try:
        columns = config["columns"]
        output_root = resolve_project_path(config, "graph_output_root")
        output_dir = output_root / args.output_name
        ensure_output_is_new(output_dir)

        input_path = resolve_project_path(config, "l2_parquet")
        metadata = spark.read.parquet(str(input_path))
        app_col = columns["l2_app_id"]
        name_col = columns["l2_name"]
        genres_col = columns["l2_genres"]
        publishers_col = columns["l2_publishers"]

        games = (
            metadata.select(
                F.concat(F.lit("game:"), F.col(app_col).cast("string")).alias("id"),
                F.lit("game").alias("vertex_type"),
                F.col(name_col).cast("string").alias("label"),
                F.col(app_col).cast("long").alias("app_id"),
            )
            .filter(F.col(app_col).isNotNull())
            .dropDuplicates(["id"])
        )

        genre_rows = explode_entity(metadata, app_col, genres_col)
        publisher_rows = explode_entity(metadata, app_col, publishers_col)

        genres = (
            genre_rows.groupBy("entity_id")
            .agg(F.min("entity_value").alias("label"))
            .select(
                F.concat(F.lit("genre:"), F.col("entity_id")).alias("id"),
                F.lit("genre").alias("vertex_type"),
                "label",
            )
            .withColumn("app_id", F.lit(None).cast("long"))
        )
        publishers = (
            publisher_rows.groupBy("entity_id")
            .agg(F.min("entity_value").alias("label"))
            .select(
                F.concat(F.lit("publisher:"), F.col("entity_id")).alias("id"),
                F.lit("publisher").alias("vertex_type"),
                "label",
            )
            .withColumn("app_id", F.lit(None).cast("long"))
        )

        vertices = games.unionByName(genres).unionByName(publishers).dropDuplicates(["id"])

        genre_edges = genre_rows.select(
            F.concat(F.lit("game:"), F.col("app_id").cast("string")).alias("src"),
            F.concat(F.lit("genre:"), F.col("entity_id")).alias("dst"),
            F.lit("has_genre").alias("relationship"),
        ).dropDuplicates(["src", "dst", "relationship"])

        publisher_edges = publisher_rows.select(
            F.concat(F.lit("game:"), F.col("app_id").cast("string")).alias("src"),
            F.concat(F.lit("publisher:"), F.col("entity_id")).alias("dst"),
            F.lit("published_by").alias("relationship"),
        ).dropDuplicates(["src", "dst", "relationship"])

        edges = genre_edges.unionByName(publisher_edges)

        vertex_ids = vertices.select("id").distinct()
        missing_src = edges.select("src").distinct().join(vertex_ids, F.col("src") == F.col("id"), "left_anti").count()
        missing_dst = edges.select("dst").distinct().join(vertex_ids, F.col("dst") == F.col("id"), "left_anti").count()
        if missing_src or missing_dst:
            raise ValueError(f"Metadata graph contains missing endpoints: src={missing_src}, dst={missing_dst}")

        vertices.write.mode("errorifexists").parquet(str(output_dir / "vertices_parquet"))
        edges.write.mode("errorifexists").parquet(str(output_dir / "edges_parquet"))

        vertex_counts = {r["vertex_type"]: int(r["count"]) for r in vertices.groupBy("vertex_type").count().collect()}
        edge_counts = {r["relationship"]: int(r["count"]) for r in edges.groupBy("relationship").count().collect()}
        report = {
            "status": "BUILT",
            "input": str(input_path),
            "output": str(output_dir),
            "vertex_counts_by_type": vertex_counts,
            "edge_counts_by_relationship": edge_counts,
            "total_vertices": vertices.count(),
            "total_edges": edges.count(),
            "missing_source_vertices": missing_src,
            "missing_destination_vertices": missing_dst,
        }
        save_json_report(report, output_dir / "metadata_graph_build_report.json")
        save_json_report(report, resolve_project_path(config, "report_output_root") / "metadata_graph_build_report.json")
        logging.info("Metadata graph built: vertices=%s edges=%s", report["total_vertices"], report["total_edges"])
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
