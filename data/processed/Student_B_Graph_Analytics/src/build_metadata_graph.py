"""Build Graph 1: games connected to their recorded genres and publishers.

The script uses only confirmed L2 fields. It does not invent developer nodes,
interpret metadata_attr_1/2/3, or split publisher strings on commas.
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
    parser = argparse.ArgumentParser(description="Build the L2 game-genre-publisher metadata graph.")
    parser.add_argument("--config", default="config/project_config.json")
    parser.add_argument("--output-name", default="metadata_graph_v1")
    args = parser.parse_args()

    configure_logging()
    config = load_config(args.config)
    spark = start_spark(config, include_graphframes=False)

    try:
        paths = config["paths"]
        columns = config["columns"]
        output_root = resolve_project_path(config, "graph_output_root")
        output_dir = output_root / args.output_name
        ensure_output_is_new(output_dir)

        input_path = resolve_project_path(config, "l2_parquet")
        if not input_path.exists():
            raise FileNotFoundError(f"L2 metadata Parquet not found: {input_path}")

        metadata = spark.read.parquet(str(input_path))
        app_col = columns["l2_app_id"]
        name_col = columns["l2_name"]
        genres_col = columns["l2_genres"]
        publishers_col = columns["l2_publishers"]
        required = [app_col, name_col, genres_col, publishers_col]
        missing = [column for column in required if column not in metadata.columns]
        if missing:
            raise ValueError(f"L2 metadata is missing required columns: {missing}")

        # Game IDs use a prefix so they cannot collide with genre or publisher IDs.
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

        # Explode the array<string> as provided. Never split publisher text on commas.
        genre_rows = (
            metadata.select(
                F.col(app_col).cast("long").alias("app_id"),
                F.explode_outer(F.col(genres_col)).cast("string").alias("entity_value"),
            )
            .filter(F.col("app_id").isNotNull())
            .filter(F.col("entity_value").isNotNull())
            .withColumn("entity_value", F.trim("entity_value"))
            .filter(F.length("entity_value") > 0)
            .withColumn("entity_key", F.lower(F.col("entity_value")))
            .withColumn("entity_id", F.sha2(F.col("entity_key"), 256))
        )
        publisher_rows = (
            metadata.select(
                F.col(app_col).cast("long").alias("app_id"),
                F.explode_outer(F.col(publishers_col)).cast("string").alias("entity_value"),
            )
            .filter(F.col("app_id").isNotNull())
            .filter(F.col("entity_value").isNotNull())
            .withColumn("entity_value", F.trim("entity_value"))
            .filter(F.length("entity_value") > 0)
            .withColumn("entity_key", F.lower(F.col("entity_value")))
            .withColumn("entity_id", F.sha2(F.col("entity_key"), 256))
        )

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

        # Defensive referential-integrity check before saving the graph.
        vertex_ids = vertices.select("id").distinct()
        missing_src = edges.select("src").distinct().join(
            vertex_ids, F.col("src") == F.col("id"), "left_anti"
        ).count()
        missing_dst = edges.select("dst").distinct().join(
            vertex_ids, F.col("dst") == F.col("id"), "left_anti"
        ).count()
        if missing_src or missing_dst:
            raise ValueError(
                f"Metadata graph contains missing endpoints: src={missing_src}, dst={missing_dst}"
            )

        vertices_path = output_dir / "vertices_parquet"
        edges_path = output_dir / "edges_parquet"
        vertices.write.mode("errorifexists").parquet(str(vertices_path))
        edges.write.mode("errorifexists").parquet(str(edges_path))

        vertex_counts = {
            row["vertex_type"]: int(row["count"])
            for row in vertices.groupBy("vertex_type").count().collect()
        }
        edge_counts = {
            row["relationship"]: int(row["count"])
            for row in edges.groupBy("relationship").count().collect()
        }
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
            "normalization": "Trim whitespace; lowercase for entity identity; SHA-256 IDs; preserve a display label.",
            "publisher_handling": "Use the L2 publishers array as-is; do not split publisher strings on commas.",
            "excluded_fields": ["metadata_attr_1", "metadata_attr_2", "metadata_attr_3", "developer (not present as a confirmed field)"],
        }
        save_json_report(report, output_dir / "metadata_graph_build_report.json")
        logging.info("Metadata graph saved to %s", output_dir)
        logging.info("Vertices: %s; edges: %s", report["total_vertices"], report["total_edges"])
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
