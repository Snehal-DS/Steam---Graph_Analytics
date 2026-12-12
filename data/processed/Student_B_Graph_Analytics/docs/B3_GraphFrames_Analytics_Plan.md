# B3 — GraphFrames Analytics Plan

## 1. Objective

Demonstrate the Track 2 graph requirement with actual vertices, edges and graph algorithms in PySpark/GraphFrames. Reuse Student A's prepared L1/L2 and shared-audience Parquet outputs. Do not rebuild pairwise relationships from the full 95,208,806-row interaction dataset unless a later experiment justifies it.

## 2. Runtime setup

Recorded environment from Student A:

- Windows 11
- Python 3.11.9
- PySpark / Spark 4.3.0
- Java Temurin/OpenJDK 17.0.20.1
- `graphframes-py==0.12.3`
- Py4J 0.10.9.9
- `local[2]`, driver memory 4g

GraphFrames installation has two components: the Python client package and the matching JVM package. The example setup uses:

```text
Python: graphframes-py==0.12.3
JVM:    io.graphframes:graphframes-spark4_2.13:0.12.3
```

Do not upgrade Spark or Java just to copy a tutorial. Check the installed environment and matching artifact first.

## 3. Execution sequence

1. Inspect the prepared Parquet schemas and samples.
2. Map the real shared-audience source, destination and weight fields.
3. Validate L2 and behavioural graph inputs.
4. Build the metadata graph.
5. Build the behavioural graph.
6. Run `tests/test_tiny_graph.py`.
7. Execute GraphFrames analytics on Graph 2 and optionally Graph 1.
8. Save outputs, runtime measurements, API settings, graph sizes and warnings.

## 4. Analytics

### Degree

Use `GraphFrame.inDegrees` and `GraphFrame.outDegrees`. In-degree counts incoming edges; out-degree counts outgoing edges. Interpret these measures only after confirming the direction convention used in Graph 2.

### Weighted degree

For the behavioural edge weight `weight`, compute:

\[
WD^{out}(v)=\sum_{(v,u)\in E}w_{vu}
\]

The supplied implementation saves weighted out-degree as a separate Spark aggregation. A corresponding weighted in-degree can be added by grouping on `dst` if needed.

### Label Propagation Algorithm (LPA)

The script calls `GraphFrame.labelPropagation(maxIter=...)`. The example uses five iterations. LPA labels are algorithmic communities; they do not automatically represent genres, publishers or meaningful human categories. Interpret communities by inspecting member games, metadata and edge weights. Record the parameter and output distribution.

### PageRank

The script calls:

```python
graph.pageRank(resetProbability=0.15, maxIter=10).run()
```

This is ordinary global PageRank. It is not a personalized recommendation list. The GraphFrames API call used here does not accept the `weight` column, so describe this as topology-based PageRank, not weighted PageRank.

### Personalized PageRank

GraphFrames provides source-personalized PageRank through the `sourceId` option. The package only runs it when `graph.personalized_source_app_id` is explicitly set and that game exists in the graph. This is a per-source influence ranking; it is not equivalent to ranking recommendations for every user.

The tiny-graph test checks whether the installed version supports the source-specific API. A successful synthetic test is not evidence that the full graph computation has completed.

## 5. Validation and reporting

Report at least:

- Number of vertices and edges.
- Vertices per type.
- Edge relationships per type (for Graph 1).
- Null IDs and missing endpoints.
- Duplicate edge count.
- Bidirectional coverage.
- Weight minimum, maximum and mean.
- In-degree and out-degree distribution.
- Weighted degree distribution.
- Number and size distribution of LPA communities.
- PageRank top nodes and score distribution.
- Exact Spark, Java, PySpark, GraphFrames Python and Maven artifact versions.
- Runtime per algorithm and the exact machine/master settings.

## 6. Runtime caution

The work environment is local mode with two Spark threads and 4 GB driver memory. This proves local execution only. It is not a distributed multi-node performance or horizontal scaling experiment. Avoid collecting full DataFrames to Python. Use small samples for labels and plots.

## 7. Expected limitations

- Graph 2 relationships were generated from a deterministic user sample, not all 3.9 million users.
- Up to 50 neighbours per source game were retained.
- The exact edge Parquet schema must be verified before building the graph.
- LPA community labels can vary with graph structure, implementation and parameters.
- Global PageRank is not a user-personalized recommender.
- Weighted degree is not weighted PageRank.
- The review corpus is not broadly aligned to L1/L2.
