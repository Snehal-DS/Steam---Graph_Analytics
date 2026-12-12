"""Inspect Student A's Parquet outputs before building any graph.

The script records schemas and a five-row sample by default. It does not count
the 95-million-row L1 dataset unless --full-counts is explicitly supplied.
"""

from __future__ import annotations

import argparse
import logging
from pathlib import Path

from project_utils import (
    configure_logging,
    dataframe_sample,
    dataframe_schema_report,
    load_config,
    resolve_project_path,
    save_json_report,
    start_spark,
)

EDGE_ROLE_CANDIDATES = {
    "src": ["src", "source", "source_id", "source_app_id", "src_app_id", "app_i", "app_id_i", "game_i"],
    "dst": ["dst", "target", "target_id", "target_app_id", "dst_app_id", "app_j", "app_id_j", "game_j"],
    "weight": ["weight", "score", "relation_score", "co_purchase_score", "c_ij", "cij"],
    "rank": ["rank", "source_rank", "neighbor_rank", "related_game_rank"],
}


def inspect_one(spark, label: str, path: Path, full_count: bool) -> dict:
    """Read a Parquet path and capture safe, useful inspection evidence."""
    logging.info("Inspecting %s: %s", label, path)
    if not path.exists():
        return {"label": label, "path": str(path), "status": "MISSING"}

    dataframe = spark.read.parquet(str(path))
    columns = dataframe.columns
    report = {
        "label": label,
        "path": str(path),
        "status": "READ_OK",
        "schema": dataframe_schema_report(dataframe),
        "sample_rows": dataframe_sample(dataframe, rows=5),
        "row_count": int(dataframe.count()) if full_count else None,
        "full_count_requested": full_count,
    }
    if label == "shared_audience_edges":
        lower_names = {name.lower(): name for name in columns}
        report["candidate_edge_column_names"] = {
            role: [lower_names[name] for name in candidates if name in lower_names]
            for role, candidates in EDGE_ROLE_CANDIDATES.items()
        }
        report["warning"] = (
            "Candidate names are hints only. Confirm the actual meaning, types, direction, "
            "score definition and rank semantics before configuring the graph scripts."
        )
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="Inspect Student A's prepared Parquet outputs.")
    parser.add_argument("--config", default="config/project_config.json", help="Project JSON configuration.")
    parser.add_argument("--full-counts", action="store_true", help="Run a full count for every existing Parquet input.")
    args = parser.parse_args()

    configure_logging()
    config = load_config(args.config)
    spark = start_spark(config, include_graphframes=False)
    try:
        inputs = [
            ("L1_interactions", "l1_parquet"),
            ("L2_metadata", "l2_parquet"),
            ("L3_monthly_aggregates", "l3_monthly_parquet"),
            ("shared_audience_edges", "shared_pairs_parquet"),
        ]
        reports = [
            inspect_one(spark, label, resolve_project_path(config, path_key), args.full_counts)
            for label, path_key in inputs
        ]
        report_path = resolve_project_path(config, "report_output_root") / "student_a_output_inspection.json"
        save_json_report({"inputs": reports, "full_counts_requested": args.full_counts}, report_path)
        print(f"\nInspection report saved to: {report_path}")
        for item in reports:
            print(f"{item['label']}: {item['status']}")
            if item.get("schema"):
                print("  columns:", ", ".join(field["column"] for field in item["schema"]))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
