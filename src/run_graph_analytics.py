"""Run GraphFrames degree, PageRank, and Label Propagation analytics on a saved graph.

Fixes the graphframes-py==0.12.3 GraphFrame.pageRank(...) return value (in 0.12.3,
pageRank returns a GraphFrame directly rather than requiring .run()).
Also records degree summaries, weighted degree (kept distinct from unweighted PageRank),
community size distributions, top-10 central games, and algorithm runtimes.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

from pyspark.sql import functions as F

BASE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BASE / "data" / "processed" / "Student_B_Graph_Analytics" / "src"))

from project_utils import configure_logging, ensure_output_is_new, load_config, resolve_project_path, save_json_report, start_spark


def summarize_numeric(df, col_name: str) -> dict[str, float]:
    row = df.agg(
        F.count("*").alias("count"),
        F.min(col_name).alias("min"),
        F.expr(f"percentile_approx({col_name}, 0.5)").alias("median"),
        F.avg(col_name).alias("mean"),
        F.max(col_name).alias("max"),
    ).first()
    return {k: (int(v) if k == "count" else round(float(v), 6)) for k, v in row.asDict().items() if v is not None}


def main() -> None:
    parser = argparse.ArgumentParser(description="Run GraphFrames analytics on a materialized graph.")
    parser.add_argument("--config", default="config/project_config.json")
    parser.add_argument("--graph-name", required=True, help="Subfolder under graph_output_root (e.g., metadata_graph_v1, behavioral_graph_v1, behavioral_graph_reciprocal_v1)")
    parser.add_argument("--output-name", required=True, help="Output subfolder under graph_output_root")
    args = parser.parse_args()

    configure_logging()
    config = load_config(args.config)
    spark = start_spark(config, include_graphframes=True)

    try:
        from graphframes import GraphFrame

        graph_root = resolve_project_path(config, "graph_output_root") / args.graph_name
        vertices_path = graph_root / "vertices_parquet"
        edges_path = graph_root / "edges_parquet"
        if not vertices_path.exists() or not edges_path.exists():
            raise FileNotFoundError(f"Graph inputs missing under: {graph_root}")

        raw_vertices = spark.read.parquet(str(vertices_path))
        # Rename vertex display 'label' to 'vertex_name' so GraphFrames LPA's 'label' community column never collides.
        if "label" in raw_vertices.columns:
            raw_vertices = raw_vertices.withColumnRenamed("label", "vertex_name")
        vertices = raw_vertices.select("id", *[c for c in ["vertex_type", "vertex_name", "app_id"] if c in raw_vertices.columns])
        edges = spark.read.parquet(str(edges_path))
        graph = GraphFrame(vertices, edges)

        output_dir = resolve_project_path(config, "graph_output_root") / args.output_name
        ensure_output_is_new(output_dir)
        output_dir.mkdir(parents=True, exist_ok=True)

        runtimes = {}

        # 1. In-degree and Out-degree via GraphFrames.
        t0 = time.perf_counter()
        in_deg = graph.inDegrees
        in_deg.write.mode("errorifexists").parquet(str(output_dir / "in_degree_parquet"))
        runtimes["in_degree_seconds"] = round(time.perf_counter() - t0, 4)

        t0 = time.perf_counter()
        out_deg = graph.outDegrees
        out_deg.write.mode("errorifexists").parquet(str(output_dir / "out_degree_parquet"))
        runtimes["out_degree_seconds"] = round(time.perf_counter() - t0, 4)

        in_deg_saved = spark.read.parquet(str(output_dir / "in_degree_parquet"))
        out_deg_saved = spark.read.parquet(str(output_dir / "out_degree_parquet"))

        # 2. Weighted degrees (separate Spark aggregation; PageRank below is unweighted topology).
        weighted_summary = {}
        if "weight" in edges.columns:
            t0 = time.perf_counter()
            w_out = edges.groupBy(F.col("src").alias("id")).agg(F.sum(F.col("weight").cast("double")).alias("weighted_out_degree"))
            w_out.write.mode("errorifexists").parquet(str(output_dir / "weighted_out_degree_parquet"))
            runtimes["weighted_out_degree_seconds"] = round(time.perf_counter() - t0, 4)

            t0 = time.perf_counter()
            w_in = edges.groupBy(F.col("dst").alias("id")).agg(F.sum(F.col("weight").cast("double")).alias("weighted_in_degree"))
            w_in.write.mode("errorifexists").parquet(str(output_dir / "weighted_in_degree_parquet"))
            runtimes["weighted_in_degree_seconds"] = round(time.perf_counter() - t0, 4)

            weighted_summary["weighted_out_degree"] = summarize_numeric(
                spark.read.parquet(str(output_dir / "weighted_out_degree_parquet")), "weighted_out_degree"
            )
            weighted_summary["weighted_in_degree"] = summarize_numeric(
                spark.read.parquet(str(output_dir / "weighted_in_degree_parquet")), "weighted_in_degree"
            )

        # 3. Label Propagation Algorithm (community detection).
        lpa_max_iter = int(config.get("graph", {}).get("lpa_max_iter", 5))
        t0 = time.perf_counter()
        lpa = graph.labelPropagation(maxIter=lpa_max_iter)
        lpa.write.mode("errorifexists").parquet(str(output_dir / "label_propagation_parquet"))
        runtimes["label_propagation_seconds"] = round(time.perf_counter() - t0, 4)

        lpa_saved = spark.read.parquet(str(output_dir / "label_propagation_parquet"))
        comm_sizes = lpa_saved.groupBy("label").count().withColumnRenamed("count", "community_size")
        top_comms = [r.asDict() for r in comm_sizes.orderBy(F.desc("community_size")).limit(10).collect()]

        # 4. Topology-based global PageRank (unweighted).
        pr_reset = float(config.get("graph", {}).get("pagerank_reset_probability", 0.15))
        pr_iter = int(config.get("graph", {}).get("pagerank_max_iter", 10))
        t0 = time.perf_counter()
        pr_graph = graph.pageRank(resetProbability=pr_reset, maxIter=pr_iter)
        pr_graph.vertices.write.mode("errorifexists").parquet(str(output_dir / "pagerank_vertices_parquet"))
        # GraphFrames 0.12.3 returns duplicate `weight` columns when input
        # edges already have weights. Preserve the validated input edge table;
        # PageRank scores are stored on vertices, and this edge output records
        # the topology and original attributes rather than a weighted score.
        pagerank_edges = edges.withColumn("weight", F.col("weight").cast("double")) if "weight" in edges.columns else edges
        pagerank_edges.write.mode("errorifexists").parquet(str(output_dir / "pagerank_edges_parquet"))
        runtimes["pagerank_seconds"] = round(time.perf_counter() - t0, 4)

        pr_saved = spark.read.parquet(str(output_dir / "pagerank_vertices_parquet"))

        # Top-10 summaries for interpretability.
        top_in_degree = [
            r.asDict()
            for r in in_deg_saved.join(vertices, "id", "left").orderBy(F.desc("inDegree"), F.asc("id")).limit(10).collect()
        ]
        top_pagerank = [
            r.asDict()
            for r in pr_saved.orderBy(F.desc("pagerank"), F.asc("id")).limit(10).collect()
        ]

        report = {
            "status": "COMPLETED",
            "spark_version": spark.version,
            "master": config["spark"]["master"],
            "driver_memory": config["spark"]["driver_memory"],
            "shuffle_partitions": config["spark"]["shuffle_partitions"],
            "graph_name": args.graph_name,
            "graph_input": str(graph_root),
            "output_dir": str(output_dir),
            "vertex_count": vertices.count(),
            "edge_count": edges.count(),
            "in_degree_summary": summarize_numeric(in_deg_saved, "inDegree"),
            "out_degree_summary": summarize_numeric(out_deg_saved, "outDegree"),
            "weighted_degree_summary": weighted_summary,
            "lpa_summary": {
                "max_iter": lpa_max_iter,
                "num_communities": comm_sizes.count(),
                "community_size_stats": summarize_numeric(comm_sizes, "community_size"),
                "top_10_communities": top_comms,
            },
            "pagerank_summary": {
                "reset_probability": pr_reset,
                "max_iter": pr_iter,
                "weighted": False,
                "stats": summarize_numeric(pr_saved, "pagerank"),
                "top_10_vertices": top_pagerank,
            },
            "top_10_in_degree": top_in_degree,
            "runtime_seconds": runtimes,
        }
        save_json_report(report, output_dir / "graph_analytics_report.json")
        save_json_report(report, resolve_project_path(config, "report_output_root") / f"{args.output_name}_report.json")
        print(f"GRAPH_ANALYTICS_COMPLETED: {args.output_name} | vertices={report['vertex_count']} | edges={report['edge_count']}")
        print(json.dumps(runtimes, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
