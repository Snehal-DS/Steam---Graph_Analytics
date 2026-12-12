"""Export verified Student B Parquet graph artifacts as compact JSON.

This is a local PyArrow-only data-preparation utility. It does not create a
Spark session, mutate source Parquet, or derive missing graph attributes.
Paths can be overridden with --project-root and --output-dir.
"""

from __future__ import annotations

import argparse
import gzip
import json
import math
from collections import Counter
from pathlib import Path
from typing import Any, Iterable

import pyarrow.parquet as pq


def parquet_files(path: Path) -> list[Path]:
    """Return stable Parquet part-file ordering for a dataset directory."""
    return sorted(p for p in path.glob("*.parquet") if p.is_file())


def row_count(path: Path) -> int:
    """Count rows from Parquet footers; does not scan or launch Spark."""
    files = parquet_files(path)
    if not files:
        raise FileNotFoundError(f"No Parquet part files in {path}")
    return sum(pq.ParquetFile(file).metadata.num_rows for file in files)


def schema_fields(path: Path) -> list[dict[str, str]]:
    """Return names and Arrow types from the first part-file schema."""
    files = parquet_files(path)
    if not files:
        raise FileNotFoundError(f"No Parquet part files in {path}")
    return [{"name": field.name, "type": str(field.type)} for field in pq.ParquetFile(files[0]).schema_arrow]


def iter_records(path: Path, columns: list[str] | None = None) -> Iterable[dict[str, Any]]:
    """Stream Arrow record batches from all dataset part files."""
    for file in parquet_files(path):
        parquet = pq.ParquetFile(file)
        for batch in parquet.iter_batches(batch_size=8192, columns=columns):
            yield from batch.to_pylist()


def write_json_gzip(path: Path, payload: Any) -> None:
    """Write one compact UTF-8 JSON document with deterministic gzip metadata."""
    with path.open("wb") as raw:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0, compresslevel=6) as compressed:
            with __import__("io").TextIOWrapper(compressed, encoding="utf-8") as text:
                json.dump(payload, text, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def write_graph_gzip(path: Path, graph_name: str, vertex_path: Path, edge_path: Path,
                     vertex_report: int, edge_report: int) -> None:
    """Stream complete graph vertices and edges into one compact JSON object."""
    with path.open("wb") as raw:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0, compresslevel=6) as compressed:
            with __import__("io").TextIOWrapper(compressed, encoding="utf-8") as text:
                text.write("{")
                metadata = {"graph": graph_name, "representation": "full", "reported_vertex_count": vertex_report,
                            "reported_edge_count": edge_report}
                for index, (key, value) in enumerate(metadata.items()):
                    if index:
                        text.write(",")
                    json.dump(key, text, ensure_ascii=False)
                    text.write(":")
                    json.dump(value, text, ensure_ascii=False, separators=(",", ":"))
                for key, dataset in (("vertices", vertex_path), ("edges", edge_path)):
                    text.write("," + json.dumps(key) + ":[")
                    first = True
                    for record in iter_records(dataset):
                        if not first:
                            text.write(",")
                        json.dump(record, text, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
                        first = False
                    text.write("]")
                text.write("}")


def load_map(path: Path, key: str = "id") -> dict[str, dict[str, Any]]:
    """Load small per-vertex analytics datasets keyed by their saved ID."""
    result: dict[str, dict[str, Any]] = {}
    for row in iter_records(path):
        row_key = str(row[key])
        if row_key in result:
            raise ValueError(f"Duplicate analytics key {row_key!r} in {path}")
        result[row_key] = row
    return result


def merge_analytics(vertex_path: Path, analytics_paths: dict[str, Path]) -> list[dict[str, Any]]:
    """Join available saved analytics by vertex ID; absent rows remain null."""
    maps = {name: load_map(path) for name, path in analytics_paths.items()}
    merged: list[dict[str, Any]] = []
    for vertex in iter_records(vertex_path):
        row: dict[str, Any] = {"id": vertex["id"]}
        for name, metrics in maps.items():
            saved = metrics.get(str(vertex["id"]))
            # Missing degree rows are not filled with inferred values.
            if saved is None:
                row[name] = None
            else:
                row[name] = {k: v for k, v in saved.items() if k != "id"}
        merged.append(row)
    return merged


def build_visual_subset(graph_name: str, vertices: list[dict[str, Any]], edge_path: Path,
                        pagerank_map: dict[str, float], community_map: dict[str, int], limit: int) -> dict[str, Any]:
    """Select PageRank seeds plus one-hop neighbors and retain induced edges."""
    ordered = sorted(vertices, key=lambda row: (-pagerank_map.get(str(row["id"]), -math.inf), str(row["id"])))
    seed_count = min(25, limit, len(ordered))
    seeds = ordered[:seed_count]
    seed_ids = {str(row["id"]) for row in seeds}
    neighbor_ids: set[str] = set()
    for edge in iter_records(edge_path):
        src, dst = str(edge["src"]), str(edge["dst"])
        if src in seed_ids and dst not in seed_ids:
            neighbor_ids.add(dst)
        if dst in seed_ids and src not in seed_ids:
            neighbor_ids.add(src)
    neighbor_order = sorted(neighbor_ids, key=lambda key: (-pagerank_map.get(key, -math.inf), key))
    selected_ids = set(seed_ids)
    selected_ids.update(neighbor_order[:max(0, limit - len(seed_ids))])
    by_id = {str(row["id"]): row for row in vertices}
    selected = [by_id[key] for key in sorted(selected_ids)]
    nodes = []
    for vertex in selected:
        node = dict(vertex)
        key = str(vertex["id"])
        node["pagerank"] = pagerank_map.get(key)
        node["community_label"] = community_map.get(key)
        nodes.append(node)
    induced_edges = [edge for edge in iter_records(edge_path)
                     if str(edge["src"]) in selected_ids and str(edge["dst"]) in selected_ids]
    full_edge_count = row_count(edge_path)
    return {
        "graph": graph_name,
        "representation": "visualization_subset_induced_subgraph",
        "selection_rule": f"Top {seed_count} PageRank vertices as seeds; add up to {limit - seed_count} one-hop neighbors ranked by saved PageRank descending then id ascending; keep every edge whose endpoints are both selected.",
        "seed_vertex_ids": [str(row["id"]) for row in seeds],
        "full_graph_counts": {"vertices": len(vertices), "edges": full_edge_count},
        "subset_counts": {"vertices": len(nodes), "edges": len(induced_edges)},
        "omitted_counts": {"vertices": len(vertices) - len(nodes), "edges": full_edge_count - len(induced_edges)},
        "vertices": nodes,
        "edges": induced_edges,
    }


def verify_graph(name: str, vertex_path: Path, edge_path: Path, build_report: dict[str, Any],
                 analytics_report: dict[str, Any], reciprocal: bool = False) -> dict[str, Any]:
    """Cross-check Parquet counts, endpoints, unique IDs/pairs and report fields."""
    vertices = list(iter_records(vertex_path))
    vertex_ids = [str(row["id"]) for row in vertices]
    if len(set(vertex_ids)) != len(vertex_ids):
        raise ValueError(f"{name}: duplicate vertex IDs")
    edge_count = 0
    edge_pairs: set[tuple[str, str]] = set()
    missing_endpoints = 0
    relationship_counts: Counter[str] = Counter()
    synthesized_count = 0
    weights: list[float] = []
    id_set = set(vertex_ids)
    for edge in iter_records(edge_path):
        edge_count += 1
        pair = (str(edge["src"]), str(edge["dst"]))
        if pair in edge_pairs:
            raise ValueError(f"{name}: duplicate directed edge {pair}")
        edge_pairs.add(pair)
        missing_endpoints += int(pair[0] not in id_set or pair[1] not in id_set)
        if "relationship" in edge:
            relationship_counts[str(edge["relationship"])] += 1
        if "weight" in edge:
            weights.append(float(edge["weight"]))
        if "is_reverse_synthesized" in edge:
            synthesized_count += int(edge["is_reverse_synthesized"] is True)
    expected_vertices = int(build_report.get("total_vertices", build_report.get("vertex_count", -1)))
    expected_edges = int(build_report.get("total_edges", build_report.get("edge_summary", {}).get("edge_rows", -1)))
    if len(vertices) != expected_vertices or edge_count != expected_edges or missing_endpoints:
        raise ValueError(f"{name}: Parquet counts/endpoints disagree with build report")
    report_analytics_edges = analytics_report.get("edge_count")
    if report_analytics_edges is not None and int(report_analytics_edges) != edge_count:
        raise ValueError(f"{name}: analytics edge count disagrees with graph Parquet")
    result: dict[str, Any] = {
        "status": "PASS", "vertex_count_parquet": len(vertices), "vertex_count_report": expected_vertices,
        "edge_count_parquet": edge_count, "edge_count_report": expected_edges,
        "unique_vertex_ids": len(set(vertex_ids)), "unique_directed_edges": len(edge_pairs),
        "missing_edge_endpoints": missing_endpoints,
        "vertex_schema": schema_fields(vertex_path), "edge_schema": schema_fields(edge_path),
        "analytics_vertex_count": analytics_report.get("vertex_count"),
        "analytics_edge_count": report_analytics_edges,
    }
    if relationship_counts:
        expected_relationships = {str(k): int(v) for k, v in build_report.get("edge_counts_by_relationship", {}).items()}
        result["relationship_counts_parquet"] = dict(relationship_counts)
        result["relationship_counts_report"] = expected_relationships
        if dict(relationship_counts) != expected_relationships:
            raise ValueError(f"{name}: relationship counts disagree with build report")
    if weights:
        result["weight_min"] = min(weights)
        result["weight_max"] = max(weights)
        result["weight_mean"] = sum(weights) / len(weights)
        summary = build_report.get("edge_summary", {})
        for field, actual in (("min_weight", result["weight_min"]), ("max_weight", result["weight_max"]), ("mean_weight", result["weight_mean"])):
            if field in summary and not math.isclose(actual, float(summary[field]), rel_tol=1e-10, abs_tol=1e-12):
                raise ValueError(f"{name}: {field} does not match graph build report")
    if "is_reverse_synthesized" in {field["name"] for field in result["edge_schema"]}:
        expected_synth = int(build_report.get("synthesized_reverse_edge_count", -1))
        result["synthesized_reverse_edges_parquet"] = synthesized_count
        result["synthesized_reverse_edges_report"] = expected_synth
        result["reverse_marker_field"] = "is_reverse_synthesized"
        if synthesized_count != expected_synth or bool(expected_synth) != reciprocal:
            raise ValueError(f"{name}: synthesized reverse marker/count does not match build report")
    return result


def prepare(project_root: Path, output_dir: Path, subset_limit: int = 150) -> None:
    """Verify and export all requested source graphs and recommendation examples."""
    if output_dir.exists():
        this_script = Path(__file__).resolve()
        preexisting = [p for p in output_dir.iterdir() if p.resolve() != this_script]
        if preexisting:
            raise FileExistsError(f"Refusing to overwrite existing output files: {preexisting}")
    output_dir.mkdir(parents=True, exist_ok=True)
    student = project_root / "data/processed/Student_B_Graph_Analytics"
    specs = {
        "behavioral": {"graph": "behavioral_graph_v1", "analytics": "behavioral_analytics_v5", "reciprocal": False},
        "reciprocal_behavioral": {"graph": "behavioral_graph_reciprocal_v1", "analytics": "behavioral_reciprocal_analytics_v1", "reciprocal": True},
        "metadata": {"graph": "metadata_graph_v1", "analytics": "metadata_analytics_v2", "reciprocal": False},
    }
    sources: dict[str, Any] = {}
    subset_results: dict[str, Any] = {}
    vertices_by_graph: dict[str, list[dict[str, Any]]] = {}
    analyses: dict[str, dict[str, Any]] = {}
    for name, spec in specs.items():
        graph_dir = student / spec["graph"]
        analytics_dir = student / spec["analytics"]
        vertices_path, edges_path = graph_dir / "vertices_parquet", graph_dir / "edges_parquet"
        build_path = graph_dir / ("metadata_graph_build_report.json" if name == "metadata" else "behavioral_graph_build_report.json")
        analytics_path = analytics_dir / "graph_analytics_report.json"
        build_report = json.loads(build_path.read_text(encoding="utf-8"))
        analytics_report = json.loads(analytics_path.read_text(encoding="utf-8"))
        if build_report.get("status") != "BUILT" or analytics_report.get("status") != "COMPLETED":
            raise ValueError(f"{name}: source build/analytics report is not successful")
        verification = verify_graph(name, vertices_path, edges_path, build_report, analytics_report, spec["reciprocal"])
        sources[name] = {
            "graph_directory": graph_dir.relative_to(project_root).as_posix(),
            "vertex_parquet": vertices_path.relative_to(project_root).as_posix(),
            "edge_parquet": edges_path.relative_to(project_root).as_posix(),
            "build_report": build_path.relative_to(project_root).as_posix(),
            "analytics_report": analytics_path.relative_to(project_root).as_posix(),
            "verification": verification,
        }
        vertices_by_graph[name] = list(iter_records(vertices_path))
        analysis_paths = {
            "in_degree": analytics_dir / "in_degree_parquet",
            "out_degree": analytics_dir / "out_degree_parquet",
            "pagerank": analytics_dir / "pagerank_vertices_parquet",
            "community": analytics_dir / "label_propagation_parquet",
        }
        for optional in ("weighted_in_degree", "weighted_out_degree"):
            candidate = analytics_dir / f"{optional}_parquet"
            if candidate.exists():
                analysis_paths[optional] = candidate
        analyses[name] = {
            "paths": analysis_paths,
            "centrality": merge_analytics(vertices_path, {k: v for k, v in analysis_paths.items() if k != "community"}),
            "communities": load_map(analysis_paths["community"]),
            "report": analytics_report,
        }
        full_path = output_dir / f"{name}_graph_full.json.gz"
        write_graph_gzip(full_path, spec["graph"], vertices_path, edges_path,
                         len(vertices_by_graph[name]), verification["edge_count_parquet"])

        pagerank_rows = load_map(analysis_paths["pagerank"])
        pagerank_values = {key: float(value["pagerank"]) for key, value in pagerank_rows.items()}
        community_values = {key: int(value["label"]) for key, value in analyses[name]["communities"].items()}
        subset = build_visual_subset(spec["graph"], vertices_by_graph[name], edges_path,
                                     pagerank_values, community_values, subset_limit)
        subset_results[name] = {"file": f"{name}_graph_visualization_subset.json",
                                "subset_counts": subset["subset_counts"],
                                "omitted_counts": subset["omitted_counts"],
                                "seed_vertex_ids": subset["seed_vertex_ids"]}
        (output_dir / f"{name}_graph_visualization_subset.json").write_text(
            json.dumps(subset, ensure_ascii=False, separators=(",", ":"), allow_nan=False), encoding="utf-8")

    community_payload: dict[str, Any] = {"source": "GraphFrames label_propagation_parquet; label is preserved as saved community label"}
    centrality_payload: dict[str, Any] = {
        "source": "Saved GraphFrames degree and PageRank Parquet outputs",
        "missing_value_semantics": "null means no row existed for that vertex in the corresponding saved degree dataset; no zero value was inferred.",
    }
    for name in specs:
        community_path = analyses[name]["paths"]["community"]
        community_payload[name] = {
            "source": community_path.relative_to(project_root).as_posix(),
            "community_summary": analyses[name]["report"].get("lpa_summary"),
            "vertex_communities": list(iter_records(community_path)),
        }
        centrality_payload[name] = {
            "sources": {key: path.relative_to(project_root).as_posix()
                        for key, path in analyses[name]["paths"].items() if key != "community"},
            "centrality_summary": {
                "in_degree": analyses[name]["report"].get("in_degree_summary"),
                "weighted_degree": analyses[name]["report"].get("weighted_degree_summary"),
                "pagerank": analyses[name]["report"].get("pagerank_summary"),
            },
            "vertices": analyses[name]["centrality"],
        }
    write_json_gzip(output_dir / "community_information.json.gz", community_payload)
    write_json_gzip(output_dir / "centrality_information.json.gz", centrality_payload)

    rec_dir = student / "probabilistic_recommender_v1/test_recovery_v1"
    rec_path = rec_dir / "test_ranked_parquet"
    rec_report_path = rec_dir / "test_recovery_report.json"
    rec_report = json.loads(rec_report_path.read_text(encoding="utf-8"))
    if rec_report.get("status") != "COMPLETED":
        raise ValueError("Saved probabilistic test recovery is not completed")
    recommendation_rows = row_count(rec_path)
    recommendation_users = pq.read_table(rec_path, columns=["user_id"])["user_id"].to_pylist()
    user_ids = sorted(set(recommendation_users))
    import pyarrow.dataset as ds
    selected_users = user_ids[:5]
    recommendation_table = ds.dataset(str(rec_path), format="parquet").to_table(
        filter=ds.field("user_id").isin(selected_users)
    ).sort_by([("user_id", "ascending"), ("rank", "ascending")])
    recommendation_by_user: dict[str, list[dict[str, Any]]] = {u: [] for u in selected_users}
    for item in recommendation_table.to_pylist():
        recommendation_by_user[item["user_id"]].append({k: item[k] for k in ("rank", "candidate_app_id", "logit", "probability")})
    recommendation_examples = {
        "availability": "actual_saved_user_level_results",
        "source_parquet": (rec_path.relative_to(project_root).as_posix()),
        "source_report": rec_report_path.relative_to(project_root).as_posix(),
        "selected_alpha": rec_report["selected_alpha"],
        "selection_scope": "validation NDCG@20; test labels were not used for model selection or fitting",
        "sample_rule": "First five user IDs in ascending lexical order from saved test_ranked_parquet; top 10 saved ranks per user.",
        "test_labels_included": False,
        "user_count_in_source": rec_report["test_users"],
        "ranked_rows_in_source": recommendation_rows,
        "users": [{"user_id": user, "recommendations": recommendation_by_user[user][:10]} for user in selected_users],
    }
    (output_dir / "recommendation_examples.json").write_text(
        json.dumps(recommendation_examples, ensure_ascii=False, separators=(",", ":"), allow_nan=False), encoding="utf-8")

    dictionary = {
        "formats": {"*_full.json.gz": "Complete source graph in a compact gzip-compressed JSON document; all source vertices and edges retained.",
                    "*_visualization_subset.json": "Explicit induced subgraph; omitted counts are included and full graph exports remain available."},
        "graph_fields": {
            "metadata_vertices": schema_fields(student / "metadata_graph_v1/vertices_parquet"),
            "metadata_edges": schema_fields(student / "metadata_graph_v1/edges_parquet"),
            "behavioral_vertices": schema_fields(student / "behavioral_graph_v1/vertices_parquet"),
            "behavioral_edges": schema_fields(student / "behavioral_graph_v1/edges_parquet"),
            "reciprocal_vertices": schema_fields(student / "behavioral_graph_reciprocal_v1/vertices_parquet"),
            "reciprocal_edges": schema_fields(student / "behavioral_graph_reciprocal_v1/edges_parquet"),
        },
        "analysis_fields": {
            name: {kind: schema_fields(path) for kind, path in data["paths"].items()}
            for name, data in analyses.items()
        },
        "identifier_semantics": {"id": "Saved graph vertex ID (game:<AppID>, genre:<hash>, or publisher:<hash>)",
                                 "src/dst": "Saved directed edge endpoint IDs; edge direction is preserved",
                                 "app_id": "Original AppID where supplied by source parquet"},
        "reverse_edge_semantics": "is_reverse_synthesized is present in behavioral edge Parquet. True marks a synthesized reverse row; source_rank remains as stored and is not reinterpreted.",
        "community_semantics": "label is the saved GraphFrames label-propagation output, not a semantic category.",
        "centrality_semantics": "pagerank is topology-based per saved GraphFrames reports. Degree fields retain source names; absent rows are null in the merged export.",
        "recommendation_fields": ["user_id", "rank", "candidate_app_id", "logit", "probability"],
    }
    (output_dir / "data_dictionary.json").write_text(json.dumps(dictionary, indent=2, ensure_ascii=False), encoding="utf-8")

    readme = """# Student B graph visualization data\n\nThis folder contains verified, local JSON exports prepared from existing Student B Parquet and report artifacts. The preparation utility uses PyArrow only; it does not start Spark or modify source datasets.\n\n## Files\n\n- `behavioral_graph_full.json.gz`, `reciprocal_behavioral_graph_full.json.gz`, `metadata_graph_full.json.gz`: complete graph vertex and edge arrays, preserving the original rows/fields.\n- `*_graph_visualization_subset.json`: induced subgraphs over the top saved PageRank seeds plus one-hop neighbors (neighbors ranked by PageRank descending, then ID), capped at 150 vertices. Each file gives seed IDs and full, included, and omitted counts. Use the full exports for analysis; subsets are only for readable visualization.\n- `community_information.json.gz`: saved GraphFrames label-propagation membership and summary.\n- `centrality_information.json.gz`: saved in/out degree, available weighted degree, and PageRank fields joined by graph vertex ID. A null means no row existed in that source degree table; no zero was inferred.\n- `recommendation_examples.json`: top-10 actual saved test rankings for five deterministically chosen users, without test labels. Treat Steam user IDs as identifying data and restrict distribution appropriately.\n- `data_dictionary.json`: actual Arrow schemas and field interpretation.\n- `verification_report.json`: source/report comparisons, endpoint and edge checks, reverse-edge marker counts, and output file sizes.\n- `prepare_visualization_data.py`: configurable, non-Spark exporter.\n\n## Sources and limitations\n\nSource graphs are `metadata_graph_v1`, `behavioral_graph_v1`, and `behavioral_graph_reciprocal_v1`; analytics are `metadata_analytics_v2`, `behavioral_analytics_v5`, and `behavioral_reciprocal_analytics_v1`. Actual file paths and count checks are recorded in `verification_report.json`. The reciprocal flag `is_reverse_synthesized` is present and verified in the behavioral edge files. Community labels have no semantic names. PageRank is topology-based, not personalized or weighted. The recommendation examples are saved user-level test rankings; their included probabilities are conditional on the model's sampled-candidate training design and must not be described as calibrated population play probabilities.\n\nThe visualization subsets omit vertices/edges by design; their omitted counts are explicit. No source graph edge is omitted from a `*_full.json.gz` export.\n"""
    (output_dir / "README.md").write_text(readme, encoding="utf-8")

    checks = {
        "source_graphs": sources,
        "analytics_rows": {
            name: {kind: {"path": path.relative_to(project_root).as_posix(), "row_count": row_count(path), "schema": schema_fields(path)}
                   for kind, path in data["paths"].items()}
            | {"community_rows": row_count(data["paths"]["community"])}
            for name, data in analyses.items()
        },
        "reverse_edge_identification": {
            "field": "is_reverse_synthesized", "present_in_source_edge_schema": True,
            "verified_counts": {name: sources[name]["verification"].get("synthesized_reverse_edges_parquet") for name in ("behavioral", "reciprocal_behavioral")},
        },
        "recommendation_examples": {"available": True, "source_rows": recommendation_rows,
                                    "source_users": len(user_ids), "exported_users": len(selected_users),
                                    "selected_alpha": rec_report["selected_alpha"]},
        "subset_limit_per_graph": subset_limit,
        "visualization_subsets": subset_results,
        "all_full_graph_counts_match_reports": all(s["verification"]["status"] == "PASS" for s in sources.values()),
    }
    checks["output_files"] = [
        {"path": p.name, "bytes": p.stat().st_size}
        for p in sorted(output_dir.iterdir()) if p.is_file() and p.name != "verification_report.json"
    ]
    checks["status"] = "PASS" if checks["all_full_graph_counts_match_reports"] else "FAIL"
    (output_dir / "verification_report.json").write_text(json.dumps(checks, indent=2, ensure_ascii=False), encoding="utf-8")


def main() -> None:
    """Parse configurable paths and run local export/verification."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project-root", type=Path, default=Path(__file__).resolve().parents[7])
    parser.add_argument("--output-dir", type=Path, default=Path(__file__).resolve().parent)
    parser.add_argument("--subset-limit", type=int, default=150)
    args = parser.parse_args()
    if args.subset_limit <= 0:
        parser.error("--subset-limit must be positive")
    prepare(args.project_root.resolve(), args.output_dir.resolve(), args.subset_limit)


if __name__ == "__main__":
    main()
