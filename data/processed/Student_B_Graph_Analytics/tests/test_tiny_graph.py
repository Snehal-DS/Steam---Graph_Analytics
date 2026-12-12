"""Small GraphFrames compatibility test for the user's actual environment.

Run only after installing graphframes-py and the matching Spark 4 JVM artifact.
This test deliberately uses four game vertices and six directed edges.
"""

from __future__ import annotations

import argparse


def main() -> None:
    parser = argparse.ArgumentParser(description="Test the installed GraphFrames APIs on a tiny graph.")
    parser.add_argument("--master", default="local[2]")
    parser.add_argument("--maven-package", default="io.graphframes:graphframes-spark4_2.13:0.12.3")
    args = parser.parse_args()

    from pyspark.sql import SparkSession
    from graphframes import GraphFrame

    spark = (
        SparkSession.builder.appName("GraphFramesTinyCompatibilityTest")
        .master(args.master)
        .config("spark.driver.memory", "2g")
        .config("spark.jars.packages", args.maven_package)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        vertices = spark.createDataFrame(
            [("game:1", "game"), ("game:2", "game"), ("game:3", "game"), ("game:4", "game")],
            ["id", "vertex_type"],
        )
        edges = spark.createDataFrame(
            [
                ("game:1", "game:2", 0.20),
                ("game:2", "game:1", 0.20),
                ("game:2", "game:3", 0.15),
                ("game:3", "game:2", 0.15),
                ("game:3", "game:4", 0.10),
                ("game:4", "game:3", 0.10),
            ],
            ["src", "dst", "weight"],
        )
        graph = GraphFrame(vertices, edges)

        in_degrees = graph.inDegrees.collect()
        out_degrees = graph.outDegrees.collect()
        lpa = graph.labelPropagation(maxIter=3)
        lpa_rows = lpa.collect()
        pagerank = graph.pageRank(resetProbability=0.15, maxIter=5).run().vertices.collect()
        ppr = graph.pageRank(resetProbability=0.15, maxIter=5, sourceId="game:1").run().vertices.collect()

        checks = {
            "vertex_count": len(vertices.collect()),
            "edge_count": len(edges.collect()),
            "in_degree_rows": len(in_degrees),
            "out_degree_rows": len(out_degrees),
            "lpa_rows": len(lpa_rows),
            "pagerank_rows": len(pagerank),
            "personalized_pagerank_rows": len(ppr),
        }
        assert checks["vertex_count"] == 4
        assert checks["edge_count"] == 6
        assert checks["in_degree_rows"] == 4
        assert checks["out_degree_rows"] == 4
        assert checks["lpa_rows"] == 4
        assert checks["pagerank_rows"] == 4
        assert checks["personalized_pagerank_rows"] == 4
        print("GRAPHFRAMES_TINY_TEST_PASSED")
        for key, value in checks.items():
            print(f"{key}: {value}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
