"""Run GraphFrames metrics and algorithms on a saved graph.

PageRank in the GraphFrames API is topology-based and does not expose a weight
column parameter. Weighted degree is therefore computed separately and is not
misreported as weighted PageRank.
"""

from __future__ import annotations

import argparse
import logging
import time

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
    parser = argparse.ArgumentParser(description="Run degree, LPA and PageRank GraphFrames analytics.")
    parser.add_argument("--config", default="config/project_config.json")
    parser.add_argument("--graph", choices=["metadata", "behavioral"], default="behavioral")
    parser.add_argument("--output-name", default=None)
    args = parser.parse_args()

    configure_logging()
    config = load_config(args.config)
    spark = start_spark(config, include_graphframes=True)

    try:
        try:
            from graphframes import GraphFrame
        except ImportError as exc:
            raise RuntimeError(
                "graphframes-py is not importable. Install the configured graphframes-py version "
                "and start Spark with its matching JVM Maven artifact."
            ) from exc

        graph_name = "metadata_graph_v1" if args.graph == "metadata" else "behavioral_graph_v1"
        graph_root = resolve_project_path(config, "graph_output_root") / graph_name
        vertices_path = graph_root / "vertices_parquet"
        edges_path = graph_root / "edges_parquet"
        if not vertices_path.exists() or not edges_path.exists():
            raise FileNotFoundError(f"Graph Parquet inputs not found under: {graph_root}")

        raw_vertices = spark.read.parquet(str(vertices_path))
        vertices = raw_vertices.select("id", *[c for c in ["vertex_type", "label", "app_id"] if c in raw_vertices.columns])
        edges = spark.read.parquet(str(edges_path))
        if not {"src", "dst"}.issubset(edges.columns):
            raise ValueError(f"Graph edge file must contain src and dst. Found: {edges.columns}")
        graph = GraphFrame(vertices, edges)

        output_name = args.output_name or f"{args.graph}_analytics_v1"
        output_dir = resolve_project_path(config, "graph_output_root") / output_name
        ensure_output_is_new(output_dir)
        output_dir.mkdir(parents=True, exist_ok=True)

        results = {}
        start = time.perf_counter()
        graph.inDegrees.write.mode("errorifexists").parquet(str(output_dir / "in_degree_parquet"))
        results["in_degree_seconds"] = round(time.perf_counter() - start, 4)

        start = time.perf_counter()
        graph.outDegrees.write.mode("errorifexists").parquet(str(output_dir / "out_degree_parquet"))
        results["out_degree_seconds"] = round(time.perf_counter() - start, 4)

        if "weight" in edges.columns:
            start = time.perf_counter()
            weighted_degree = (
                edges.select(F.col("src").alias("id"), F.col("weight").cast("double").alias("weighted_degree"))
                .groupBy("id").agg(F.sum("weighted_degree").alias("weighted_out_degree"))
            )
            weighted_degree.write.mode("errorifexists").parquet(str(output_dir / "weighted_out_degree_parquet"))
            results["weighted_out_degree_seconds"] = round(time.perf_counter() - start, 4)

        max_iter_lpa = int(config.get("graph", {}).get("lpa_max_iter", 5))
        start = time.perf_counter()
        lpa = graph.labelPropagation(maxIter=max_iter_lpa)
        lpa.write.mode("errorifexists").parquet(str(output_dir / "label_propagation_parquet"))
        results["label_propagation_seconds"] = round(time.perf_counter() - start, 4)

        max_iter_pr = int(config.get("graph", {}).get("pagerank_max_iter", 10))
        reset_probability = float(config.get("graph", {}).get("pagerank_reset_probability", 0.15))
        start = time.perf_counter()
        pagerank = graph.pageRank(resetProbability=reset_probability, maxIter=max_iter_pr).run()
        pagerank.vertices.write.mode("errorifexists").parquet(str(output_dir / "pagerank_vertices_parquet"))
        pagerank.edges.write.mode("errorifexists").parquet(str(output_dir / "pagerank_edges_parquet"))
        results["pagerank_seconds"] = round(time.perf_counter() - start, 4)

        # Personalized PageRank is tested only when a real source AppID is configured.
        source_app_id = config.get("graph", {}).get("personalized_source_app_id")
        ppr_result = "SKIPPED_NO_SOURCE_CONFIGURED"
        if source_app_id is not None:
            source_id = f"game:{int(source_app_id)}"
            if vertices.filter(F.col("id") == source_id).limit(1).count() == 0:
                ppr_result = f"SKIPPED_SOURCE_NOT_IN_GRAPH:{source_id}"
            else:
                start = time.perf_counter()
                ppr = graph.pageRank(
                    resetProbability=reset_probability,
                    maxIter=max_iter_pr,
                    sourceId=source_id,
                ).run()
                ppr.vertices.write.mode("errorifexists").parquet(str(output_dir / "personalized_pagerank_vertices_parquet"))
                results["personalized_pagerank_seconds"] = round(time.perf_counter() - start, 4)
                ppr_result = f"SUCCESS:{source_id}"

        report = {
            "status": "COMPLETED",
            "graph": args.graph,
            "graph_input": str(graph_root),
            "output": str(output_dir),
            "vertex_count": vertices.count(),
            "edge_count": edges.count(),
            "algorithms": {
                "in_degree": "GraphFrame.inDegrees",
                "out_degree": "GraphFrame.outDegrees",
                "weighted_out_degree": "sum(edge.weight) grouped by src; separate from PageRank",
                "label_propagation": {"api": "GraphFrame.labelPropagation", "maxIter": max_iter_lpa},
                "pagerank": {"api": "GraphFrame.pageRank", "resetProbability": reset_probability, "maxIter": max_iter_pr, "weighted": False},
                "personalized_pagerank": {"result": ppr_result, "api": "GraphFrame.pageRank(sourceId=...)"},
            },
            "runtime_seconds": results,
            "warning": "Runtime and success values are recorded only after this script is run in the user's Spark environment.",
        }
        save_json_report(report, output_dir / "graph_analytics_report.json")
        logging.info("Graph analytics completed: %s", output_dir)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
