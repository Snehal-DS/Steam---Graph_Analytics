# Student B graph visualization data

This folder contains verified, local JSON exports prepared from existing Student B Parquet and report artifacts. The preparation utility uses PyArrow only; it does not start Spark or modify source datasets.

## Files

- `behavioral_graph_full.json.gz`, `reciprocal_behavioral_graph_full.json.gz`, `metadata_graph_full.json.gz`: complete graph vertex and edge arrays, preserving the original rows/fields.
- `*_graph_visualization_subset.json`: induced subgraphs over the top saved PageRank seeds plus one-hop neighbors (neighbors ranked by PageRank descending, then ID), capped at 150 vertices. Each file gives seed IDs and full, included, and omitted counts. Use the full exports for analysis; subsets are only for readable visualization.
- `community_information.json.gz`: saved GraphFrames label-propagation membership and summary.
- `centrality_information.json.gz`: saved in/out degree, available weighted degree, and PageRank fields joined by graph vertex ID. A null means no row existed in that source degree table; no zero was inferred.
- `recommendation_examples.json`: top-10 actual saved test rankings for five deterministically chosen users, without test labels. Treat Steam user IDs as identifying data and restrict distribution appropriately.
- `recommendation_game_catalog.json`: small name lookup for only the AppIDs in the saved examples; derived from the verified behavioral graph export and contains no user IDs or recommendation scores.
- `data_dictionary.json`: actual Arrow schemas and field interpretation.
- `verification_report.json`: source/report comparisons, endpoint and edge checks, reverse-edge marker counts, and output file sizes.
- `prepare_visualization_data.py`: configurable, non-Spark exporter.

## Sources and limitations

Source graphs are `metadata_graph_v1`, `behavioral_graph_v1`, and `behavioral_graph_reciprocal_v1`; analytics are `metadata_analytics_v2`, `behavioral_analytics_v5`, and `behavioral_reciprocal_analytics_v1`. Actual file paths and count checks are recorded in `verification_report.json`. The reciprocal flag `is_reverse_synthesized` is present and verified in the behavioral edge files. Community labels have no semantic names. PageRank is topology-based, not personalized or weighted. The recommendation examples are saved user-level test rankings; their included probabilities are conditional on the model's sampled-candidate training design and must not be described as calibrated population play probabilities.

The visualization subsets omit vertices/edges by design; their omitted counts are explicit. No source graph edge is omitted from a `*_full.json.gz` export.
