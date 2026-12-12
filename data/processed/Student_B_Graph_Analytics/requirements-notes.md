# Environment and package notes

## Recorded environment from Student A's work log

| Component | Recorded value |
|---|---|
| OS | Windows 11 |
| Python | 3.11.9 |
| PySpark / Spark | 4.3.0 |
| Java | Temurin / OpenJDK 17.0.20.1 |
| GraphFrames Python | `graphframes-py==0.12.3` |
| Py4J | 0.10.9.9 |
| Master | `local[2]` |
| Driver memory | `4g` |
| Hadoop home | `D:\hadoop-3.5.0\hadoop-3.5.0\hadoop-3.5.0` |

These values are recorded in Student A's work log. Verify them on the actual machine before installing or changing dependencies.

## GraphFrames has two pieces

1. Python client: `graphframes-py==0.12.3`.
2. JVM core for Spark 4 / Scala 2.13: `io.graphframes:graphframes-spark4_2.13:0.12.3`.

The JVM package is loaded through Spark's Maven package mechanism before the SparkContext is created. The scripts set `spark.jars.packages` when `include_graphframes=True`.

## Minimal package command

```powershell
python -m pip install "graphframes-py==0.12.3"
```

Do not `pip install pyspark` over an existing working Spark installation unless the project owner deliberately chooses to change it. Confirm `python -m pip show pyspark` first. Spark and Java compatibility should be checked in the installed environment, not inferred from the package version string alone.

## Graph algorithm semantics

- `inDegrees` and `outDegrees` are GraphFrame degree aggregations.
- Weighted out-degree is `SUM(weight)` grouped by source vertex; the project script calculates it separately.
- Label Propagation assigns community labels. Community labels are algorithm outputs, not semantic game categories.
- Ordinary PageRank is a global topology-based centrality score.
- GraphFrames also has a `sourceId` option for source-personalized PageRank. That is a different computation and should be named correctly.
- The GraphFrames PageRank API does not take the project edge-weight column as an argument. Do not describe the result as weighted PageRank.

## Environment smoke test

Run `tests/test_tiny_graph.py` before processing the full project graph. Save the terminal output. A passing tiny test proves that those APIs execute on a synthetic graph in that environment; it does not prove the project graph is valid or that full-data runtime is acceptable.
