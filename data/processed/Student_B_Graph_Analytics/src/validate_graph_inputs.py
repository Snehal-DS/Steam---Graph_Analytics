"""Validate L2 metadata and Student A's shared-audience edge file.

If edge column mappings are blank, this script prints the actual schema and
stops before guessing. Fill in columns.edge_src, edge_dst and edge_weight
only after reviewing the inspection report.
"""

from __future__ import annotations

import argparse
import logging

from pyspark.sql import functions as F

from project_utils import (
    configure_logging,
    dataframe_schema_report,
    load_config,
    resolve_project_path,
    save_json_report,
    start_spark,
)


def main() -> None:
    parser = argparse.ArgumentParser(description="Validate the inputs used by Student B's graphs.")
    parser.add_argument("--config", default="config/project_config.json")
    args = parser.parse_args()
    configure_logging()
    config = load_config(args.config)
    spark = start_spark(config, include_graphframes=False)
    try:
        columns = config["columns"]
        report = {"l2": {}, "shared_audience_edges": {}, "validation_status": "INCOMPLETE"}

        l2_path = resolve_project_path(config, "l2_parquet")
        if not l2_path.exists():
            raise FileNotFoundError(f"L2 metadata Parquet not found: {l2_path}")
        metadata = spark.read.parquet(str(l2_path))
        required_l2 = [columns["l2_app_id"], columns["l2_name"], columns["l2_genres"], columns["l2_publishers"]]
        missing_l2 = [name for name in required_l2 if name not in metadata.columns]
        report["l2"] = {
            "path": str(l2_path),
            "schema": dataframe_schema_report(metadata),
            "required_columns": required_l2,
            "missing_columns": missing_l2,
        }
        if missing_l2:
            raise ValueError(f"L2 metadata is missing required columns: {missing_l2}")
        report["l2"].update({
            "row_count": metadata.count(),
            "distinct_app_ids": metadata.select(F.col(columns["l2_app_id"])).distinct().count(),
            "null_app_ids": metadata.filter(F.col(columns["l2_app_id"]).isNull()).count(),
            "null_names": metadata.filter(F.col(columns["l2_name"]).isNull()).count(),
        })

        edges_path = resolve_project_path(config, "shared_pairs_parquet")
        if not edges_path.exists():
            raise FileNotFoundError(f"Shared-audience edge Parquet not found: {edges_path}")
        raw_edges = spark.read.parquet(str(edges_path))
        src_col = columns.get("edge_src", "").strip()
        dst_col = columns.get("edge_dst", "").strip()
        weight_col = columns.get("edge_weight", "").strip()
        mapping = {"src": src_col, "dst": dst_col, "weight": weight_col}
        mapping_missing = [role for role, name in mapping.items() if not name]
        mapping_invalid = [name for name in mapping.values() if name and name not in raw_edges.columns]
        report["shared_audience_edges"] = {
            "path": str(edges_path),
            "schema": dataframe_schema_report(raw_edges),
            "sample_rows": [row.asDict(recursive=True) for row in raw_edges.limit(5).collect()],
            "configured_mapping": mapping,
            "mapping_missing_roles": mapping_missing,
            "mapping_invalid_columns": mapping_invalid,
        }

        if mapping_missing or mapping_invalid:
            report["shared_audience_edges"]["status"] = "SCHEMA_MAPPING_REQUIRED"
            report["validation_status"] = "WAITING_FOR_EDGE_COLUMN_MAPPING"
            output = resolve_project_path(config, "report_output_root") / "graph_input_validation.json"
            save_json_report(report, output)
            print("The edge schema was read, but no column names were guessed.")
            print("Inspect the sample and configure columns.edge_src, edge_dst and edge_weight.")
            print(f"Report saved to: {output}")
            return

        normalized = raw_edges.select(
            F.col(src_col).cast("long").alias("src_app_id"),
            F.col(dst_col).cast("long").alias("dst_app_id"),
            F.col(weight_col).cast("double").alias("weight"),
        )
        null_endpoint_rows = normalized.filter(
            F.col("src_app_id").isNull() | F.col("dst_app_id").isNull()
        ).count()
        self_loop_rows = normalized.filter(F.col("src_app_id") == F.col("dst_app_id")).count()
        bad_weight_rows = normalized.filter(
            F.col("weight").isNull()
            | F.isnan("weight")
            | (F.abs(F.col("weight")) == F.lit(float("inf")))
            | (F.col("weight") < F.lit(float(config["graph"].get("expected_weight_min", 0.0))))
            | (F.col("weight") > F.lit(float(config["graph"].get("expected_weight_max", 0.5))))
        ).count()
        duplicate_directed_pairs = (
            normalized.groupBy("src_app_id", "dst_app_id").count().filter(F.col("count") > 1).count()
        )
        unique_pairs = normalized.select("src_app_id", "dst_app_id").distinct()
        reverse_pairs = unique_pairs.select(
            F.col("dst_app_id").alias("src_app_id"), F.col("src_app_id").alias("dst_app_id")
        ).distinct()
        missing_reverse_pairs = unique_pairs.join(
            reverse_pairs, ["src_app_id", "dst_app_id"], "left_anti"
        ).count()
        endpoints = (
            normalized.select(F.col("src_app_id").alias("app_id"))
            .unionByName(normalized.select(F.col("dst_app_id").alias("app_id")))
            .distinct()
        )
        l2_ids = metadata.select(F.col(columns["l2_app_id"]).cast("long").alias("app_id")).distinct()
        endpoints_without_l2_metadata = endpoints.join(l2_ids, "app_id", "left_anti").count()
        weight_summary = normalized.agg(
            F.min("weight").alias("min_weight"),
            F.max("weight").alias("max_weight"),
            F.avg("weight").alias("mean_weight"),
        ).first().asDict()

        report["shared_audience_edges"].update({
            "status": "VALIDATED_WITH_REPORTED_COUNTS",
            "row_count": normalized.count(),
            "distinct_directed_pairs": unique_pairs.count(),
            "null_endpoint_rows": null_endpoint_rows,
            "self_loop_rows": self_loop_rows,
            "invalid_weight_rows": bad_weight_rows,
            "duplicate_directed_pairs": duplicate_directed_pairs,
            "directed_pairs_missing_reverse": missing_reverse_pairs,
            "is_fully_bidirectional": missing_reverse_pairs == 0,
            "unique_endpoint_games": endpoints.count(),
            "endpoints_without_l2_metadata": endpoints_without_l2_metadata,
            "weight_summary": weight_summary,
            "weight_bounds_checked": {
                "minimum": config["graph"].get("expected_weight_min", 0.0),
                "maximum": config["graph"].get("expected_weight_max", 0.5),
            },
        })
        pass_checks = (
            null_endpoint_rows == 0
            and bad_weight_rows == 0
            and duplicate_directed_pairs == 0
            and self_loop_rows == 0
        )
        report["validation_status"] = "PASS" if pass_checks else "REVIEW_REQUIRED"
        output = resolve_project_path(config, "report_output_root") / "graph_input_validation.json"
        save_json_report(report, output)
        print(f"Graph input validation: {report['validation_status']}")
        print(f"Directed pairs: {report['shared_audience_edges']['distinct_directed_pairs']:,}")
        print(f"Missing reverse pairs: {missing_reverse_pairs:,}")
        print(f"Saved report: {output}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
