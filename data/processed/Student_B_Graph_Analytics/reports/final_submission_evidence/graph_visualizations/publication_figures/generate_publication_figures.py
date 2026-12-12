#!/usr/bin/env python3
"""Generate Student B publication figures from verified saved exports and reports.

Run from the project root:
  python data/processed/Student_B_Graph_Analytics/reports/final_submission_evidence/graph_visualizations/publication_figures/generate_publication_figures.py
No Spark, GraphFrames, model fitting, or evaluation jobs are launched.
"""
from __future__ import annotations
import csv
import gzip
import json
import math
import re
from collections import Counter
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.collections import LineCollection
from matplotlib.lines import Line2D
from matplotlib.patches import FancyArrowPatch, Patch
import networkx as nx
import numpy as np

PROJECT = Path(__file__).resolve().parents[7]
STUDENT = PROJECT / "data" / "processed" / "Student_B_Graph_Analytics"
EVIDENCE = STUDENT / "reports" / "final_submission_evidence"
VIZ_DATA = EVIDENCE / "graph_visualizations" / "data"
OUT = EVIDENCE / "graph_visualizations" / "publication_figures"
BASELINE = PROJECT / "data" / "processed" / "shared_audience_baseline_v1" / "shared_audience_evaluation_metrics.csv"
PROB = STUDENT / "probabilistic_recommender_v1"
RECOVERY = PROB / "test_recovery_v1" / "test_recovery_report.json"
COMPARISON = EVIDENCE / "PROBABILISTIC_VS_BASELINE_TEST_COMPARISON.csv"
SUMMARY = EVIDENCE / "STUDENT_B_FINAL_EVIDENCE_SUMMARY.md"

BG = "#F7F8FA"
INK = "#252A31"
BLUE = "#5078A8"
BURGUNDY = "#A13D50"
PLUM = "#796582"
SLATE = "#AAB2BF"
PALETTE = [BLUE, BURGUNDY, PLUM, SLATE]
DARK_SLATE = "#687583"
GRID = "#DCE1E7"

plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 8.5, "axes.titlesize": 11,
    "axes.labelsize": 9, "xtick.labelsize": 8, "ytick.labelsize": 8,
    "text.color": INK, "axes.labelcolor": INK, "axes.edgecolor": "#89939F",
    "xtick.color": INK, "ytick.color": INK, "savefig.facecolor": BG,
    "figure.facecolor": BG, "axes.facecolor": BG, "svg.fonttype": "none",
    "pdf.fonttype": 42, "ps.fonttype": 42,
})


def read_json(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def read_gzip_json(path: Path):
    with gzip.open(path, "rt", encoding="utf-8") as f:
        return json.load(f)


def close(a, b, tol=1e-9):
    return abs(float(a) - float(b)) <= tol


def load_and_validate():
    verification = read_json(VIZ_DATA / "verification_report.json")
    assert verification.get("status") == "PASS", "Graph export verification is not PASS."
    assert verification.get("all_full_graph_counts_match_reports") is True, "Full graph counts do not match saved reports."
    expected = {
        "behavioral": (2527, 125062),
        "reciprocal_behavioral": (2527, 199926),
        "metadata": (2940, 6185),
    }
    file_names = {
        "behavioral": "behavioral_graph_full.json.gz",
        "reciprocal_behavioral": "reciprocal_behavioral_graph_full.json.gz",
        "metadata": "metadata_graph_full.json.gz",
    }
    graph_data, build_reports, analytics_reports = {}, {}, {}
    report_paths = {
        "behavioral": ("behavioral_graph_v1/behavioral_graph_build_report.json", "behavioral_analytics_v5/graph_analytics_report.json"),
        "reciprocal_behavioral": ("behavioral_graph_reciprocal_v1/behavioral_graph_build_report.json", "behavioral_reciprocal_analytics_v1/graph_analytics_report.json"),
        "metadata": ("metadata_graph_v1/metadata_graph_build_report.json", "metadata_analytics_v2/graph_analytics_report.json"),
    }
    for name, (vertices, edges) in expected.items():
        graph_data[name] = read_gzip_json(VIZ_DATA / file_names[name])
        actual = (len(graph_data[name]["vertices"]), len(graph_data[name]["edges"]))
        assert actual == (vertices, edges), f"{name} full export count mismatch: {actual}"
        source = verification["source_graphs"][name]["verification"]
        assert source.get("status") == "PASS", f"{name} graph source verification did not pass."
        assert (source.get("vertex_count_parquet"), source.get("edge_count_parquet")) == (vertices, edges)
        build_reports[name] = read_json(STUDENT / report_paths[name][0])
        analytics_reports[name] = read_json(STUDENT / report_paths[name][1])
        if name == "metadata":
            assert (build_reports[name]["total_vertices"], build_reports[name]["total_edges"]) == (vertices, edges)
        else:
            assert build_reports[name]["vertex_count"] == vertices
        assert (analytics_reports[name]["vertex_count"], analytics_reports[name]["edge_count"]) == (vertices, edges)

    rev_edges = graph_data["reciprocal_behavioral"]["edges"]
    synth = sum(bool(e.get("is_reverse_synthesized")) for e in rev_edges)
    assert synth == 74864 == verification["source_graphs"]["reciprocal_behavioral"]["verification"]["synthesized_reverse_edges_parquet"]

    # Verify metadata roles and relation totals directly from the complete export.
    metadata_types = Counter(v.get("vertex_type") for v in graph_data["metadata"]["vertices"])
    metadata_rels = Counter(e.get("relationship") for e in graph_data["metadata"]["edges"])
    assert metadata_types == {"game": 2238, "genre": 22, "publisher": 680}
    assert metadata_rels == {"has_genre": 3842, "published_by": 2343}

    communities = read_gzip_json(VIZ_DATA / "community_information.json.gz")
    community_sizes = {}
    for group, expected_count in [("behavioral", 29), ("reciprocal_behavioral", 17)]:
        counts = Counter(row["label"] for row in communities[group]["vertex_communities"])
        summary = communities[group]["community_summary"]
        assert len(counts) == expected_count == summary["num_communities"]
        assert sum(counts.values()) == 2527
        community_sizes[group] = counts

    centrality = read_gzip_json(VIZ_DATA / "centrality_information.json.gz")
    in_degrees = {}
    pageranks = {}
    for group, expected_rows in [("behavioral", 2490), ("reciprocal_behavioral", 2527)]:
        rows = centrality[group]["vertices"]
        in_degrees[group] = [row["in_degree"]["inDegree"] for row in rows if row.get("in_degree") is not None and row["in_degree"].get("inDegree") is not None]
        pageranks[group] = {str(row["id"]): row["pagerank"]["pagerank"] for row in rows if row.get("pagerank") is not None and row["pagerank"].get("pagerank") is not None}
        assert len(in_degrees[group]) == expected_rows
        assert len(pageranks[group]) == 2527

    recovery = read_json(RECOVERY)
    assert recovery.get("status") == "COMPLETED"
    assert recovery.get("selected_alpha") == 0.6
    assert recovery.get("test_users") == 50000
    assert recovery.get("training_rerun") is False and recovery.get("validation_rerun") is False
    assert recovery.get("test_labels_used_for_model_selection_or_fitting") is False
    assert recovery.get("documented_overlap_pairs_excluded") == 1

    baseline_rows = list(csv.DictReader(BASELINE.open(encoding="utf-8-sig", newline="")))
    baseline = {int(row["k"]): row for row in baseline_rows}
    assert set(baseline) == {10, 20}
    for row in baseline.values():
        assert int(row["test_users"]) == 50000
    test = recovery["test_metrics"]
    comparison_rows = list(csv.DictReader(COMPARISON.open(encoding="utf-8-sig", newline="")))
    comparison = {(row["metric"], int(row["cutoff"])): row for row in comparison_rows}
    for k in (10, 20):
        for metric in ("precision", "recall", "ndcg"):
            p_value = test[str(k)][metric]
            b_value = float(baseline[k][metric])
            c = comparison[(metric, k)]
            assert int(c["evaluated_users"]) == 50000
            assert close(c["probabilistic_alpha_0_6"], p_value, 1e-10)
            assert close(c["shared_audience_baseline"], b_value, 1e-10)
            assert close(c["absolute_difference"], p_value - b_value, 1e-9)
            assert close(c["relative_difference_percent"], (p_value - b_value) / b_value * 100, 2e-6)

    # The final summary is a second independent presentation of the saved comparison.
    summary_text = SUMMARY.read_text(encoding="utf-8")
    section = summary_text.split("## Test comparison", 1)[1].split("\n## ", 1)[0]
    summary_rows = {}
    for line in section.splitlines():
        if not line.startswith("|") or "Metric" in line or set(line.replace("|", "").strip()) <= {"-", ":"}:
            continue
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        if len(cells) == 5 and "@" in cells[0]:
            m = re.match(r"(Precision|Recall|NDCG)@(10|20)", cells[0], flags=re.I)
            if m:
                summary_rows[(m.group(1).lower(), int(m.group(2)))] = [
                    float(x.strip().replace("+", "").replace("%", "")) for x in cells[1:]
                ]
    assert len(summary_rows) == 6, "Could not parse all six metrics from the final evidence summary."
    for key, row in summary_rows.items():
        metric, k = key
        p_value, b_value = test[str(k)][metric], float(baseline[k][metric])
        assert close(row[0], p_value, 2e-9) and close(row[1], b_value, 2e-9)
        assert close(row[2], p_value - b_value, 2e-9)
        # The summary renders relative change to four decimal places (%).
        assert close(row[3], (p_value - b_value) / b_value * 100, 5.1e-5)

    return {
        "verification": verification, "expected": expected, "graph_data": graph_data,
        "build_reports": build_reports, "analytics_reports": analytics_reports,
        "metadata_types": metadata_types, "metadata_rels": metadata_rels,
        "community_sizes": community_sizes, "centrality": centrality,
        "in_degrees": in_degrees, "pageranks": pageranks,
        "recovery": recovery, "baseline": baseline, "test": test,
        "comparison": comparison,
    }


_LAYOUT_CACHE = {}


def layout_for(data):
    cached = _LAYOUT_CACHE.get(id(data))
    if cached is not None:
        return cached
    graph = nx.Graph()
    ids = [str(v["id"]) for v in data["vertices"]]
    graph.add_nodes_from(ids)
    graph.add_edges_from((str(e["src"]), str(e["dst"])) for e in data["edges"])
    # A seeded force layout gives a readable spread for these dense graphs;
    # the undirected projection is used only for positions, never for counts.
    positions = nx.spring_layout(graph, dim=2, weight=None, seed=4206,
                                 iterations=35, threshold=0.01, scale=1.0)
    _LAYOUT_CACHE[id(data)] = positions
    return positions


def segments_for(edges, index, coords):
    src = np.fromiter((index[str(e["src"])] for e in edges), dtype=np.int32, count=len(edges))
    dst = np.fromiter((index[str(e["dst"])] for e in edges), dtype=np.int32, count=len(edges))
    return np.stack((coords[src], coords[dst]), axis=1), src, dst


def sample_arrows(ax, edges, src_idx, dst_idx, coords, color, count=70, seed=4206):
    if not edges:
        return
    rng = np.random.default_rng(seed)
    chosen = np.sort(rng.choice(len(edges), size=min(count, len(edges)), replace=False))
    for i in chosen:
        a, b = coords[src_idx[i]], coords[dst_idx[i]]
        ax.add_patch(FancyArrowPatch(a, b, arrowstyle="-|>", mutation_scale=4.0,
                                     linewidth=0.35, color=color, alpha=0.60,
                                     shrinkA=1.6, shrinkB=2.0, zorder=2))


def save_figure(fig, stem):
    for ext, kwargs in [("png", {"dpi": 320}), ("svg", {}), ("pdf", {})]:
        fig.savefig(OUT / f"{stem}.{ext}", bbox_inches="tight", facecolor=BG, **kwargs)
    plt.close(fig)


def add_source_note(fig, text):
    fig.text(0.5, 0.018, text, ha="center", va="bottom", fontsize=7.4, color=DARK_SLATE)


def figure_network_behavioral(data, pagerank, reciprocal=False):
    name = "reciprocal_behavioral" if reciprocal else "behavioral"
    expected = 199926 if reciprocal else 125062
    synth_count = sum(bool(e.get("is_reverse_synthesized")) for e in data["edges"]) if reciprocal else 0
    positions = layout_for(data)
    ids = [str(v["id"]) for v in data["vertices"]]
    index = {node_id: i for i, node_id in enumerate(ids)}
    coords = np.asarray([positions[node_id] for node_id in ids], dtype=float)
    edges = data["edges"]
    segments, src_idx, dst_idx = segments_for(edges, index, coords)
    pr = np.asarray([pagerank.get(node_id, np.nan) for node_id in ids], dtype=float)
    valid = np.isfinite(pr)
    max_pr = float(np.nanmax(pr)) if np.any(valid) else 1.0
    sizes = 4.2 + 19.0 * np.sqrt(np.clip(np.nan_to_num(pr, nan=0.0), 0, max_pr) / max_pr)

    fig, ax = plt.subplots(figsize=(7.16, 5.15))
    fig.subplots_adjust(top=0.86, bottom=0.11, left=0.04, right=0.98)
    if reciprocal:
        synth_mask = np.asarray([bool(e.get("is_reverse_synthesized")) for e in edges])
        original_mask = ~synth_mask
        original = LineCollection(segments[original_mask], colors=SLATE, linewidths=0.22,
                                  alpha=0.055, rasterized=True, zorder=0)
        reverse = LineCollection(segments[synth_mask], colors=PLUM, linewidths=0.30,
                                 linestyles="dashed", alpha=0.28, rasterized=True, zorder=1)
        ax.add_collection(original); ax.add_collection(reverse)
        sample_arrows(ax, [e for e, keep in zip(edges, original_mask) if keep],
                      src_idx[original_mask], dst_idx[original_mask], coords, BLUE, count=65, seed=8)
        legend = [
            Line2D([0], [0], marker="o", color="none", markerfacecolor=BLUE, markeredgecolor="none", markersize=5, label="Game vertex; size ∝ saved PageRank"),
            Line2D([0], [0], color=SLATE, lw=1.2, label=f"Original directed edge ({int(original_mask.sum()):,} in export)"),
            Line2D([0], [0], color=PLUM, lw=1.2, ls="--", label=f"Synthesized reverse ({synth_count:,}; dashed)"),
            Line2D([0], [0], color=BLUE, lw=1.0, marker=">", markersize=4, label="Arrowheads show direction on a readability sample"),
        ]
        title = "Reciprocal behavioral graph"
        subtitle = f"Complete export · {len(ids):,} vertices · {expected:,} directed edges · {synth_count:,} synthesized reverse edges"
        note = "All exported vertices and edges are plotted; seeded force-directed positions use an undirected projection only for layout."
        stem = "FigB_Reciprocal_Behavioral_Graph"
    else:
        collection = LineCollection(segments, colors=SLATE, linewidths=0.22, alpha=0.065,
                                   rasterized=True, zorder=0)
        ax.add_collection(collection)
        sample_arrows(ax, edges, src_idx, dst_idx, coords, DARK_SLATE, count=75, seed=17)
        legend = [
            Line2D([0], [0], marker="o", color="none", markerfacecolor=BLUE, markeredgecolor="none", markersize=5, label="Game vertex; size ∝ saved PageRank"),
            Line2D([0], [0], color=SLATE, lw=1.0, label=f"Directed edge ({expected:,} in export)"),
            Line2D([0], [0], color=DARK_SLATE, lw=1.0, marker=">", markersize=4, label="Arrowheads indicate direction on a readability sample"),
        ]
        title = "Directed behavioral graph"
        subtitle = f"Complete export · {len(ids):,} vertices · {expected:,} directed shared-audience edges"
        note = "All exported vertices and edges are plotted; seeded force-directed positions use an undirected projection only for layout."
        stem = "FigA_Behavioral_Directed_Graph"
    ax.scatter(coords[valid, 0], coords[valid, 1], s=sizes[valid], c=BLUE, edgecolors=BG,
               linewidths=0.18, alpha=0.92, zorder=3, rasterized=True)
    ax.legend(handles=legend, loc="lower left", frameon=True, facecolor=BG, edgecolor=GRID,
              framealpha=0.95, fontsize=7.2, borderpad=0.55, handlelength=2.0)
    ax.set_aspect("equal", adjustable="datalim"); ax.margins(0.04); ax.axis("off")
    fig.suptitle(title, x=0.5, y=0.975, fontsize=13, fontweight="bold", color=INK)
    fig.text(0.5, 0.925, subtitle, ha="center", va="center", fontsize=8.5, color=DARK_SLATE)
    add_source_note(fig, note)
    save_figure(fig, stem)


def figure_metadata(data, pagerank, type_counts, rel_counts):
    positions = layout_for(data)
    vertices, edges = data["vertices"], data["edges"]
    ids = [str(v["id"]) for v in vertices]
    index = {node_id: i for i, node_id in enumerate(ids)}
    coords = np.asarray([positions[node_id] for node_id in ids], dtype=float)
    segments, src_idx, dst_idx = segments_for(edges, index, coords)
    rels = np.asarray([e.get("relationship", "") for e in edges])
    for rel, color in [("has_genre", BLUE), ("published_by", PLUM)]:
        mask = rels == rel
        ax_edges = LineCollection(segments[mask], colors=color, linewidths=0.42,
                                  alpha=0.25, rasterized=True, zorder=0)
        plt.gca().add_collection(ax_edges)
    ax = plt.gca()
    # Direction indicators are sampled only to preserve legibility; every saved edge is in the link layer.
    sample_arrows(ax, edges, src_idx, dst_idx, coords, DARK_SLATE, count=50, seed=31)
    markers = {"game": "o", "genre": "^", "publisher": "s"}
    colors = {"game": BLUE, "genre": BURGUNDY, "publisher": PLUM}
    values = np.asarray([pagerank.get(str(v["id"]), np.nan) for v in vertices], dtype=float)
    max_pr = float(np.nanmax(values))
    for role in ("game", "genre", "publisher"):
        indices = [i for i, v in enumerate(vertices) if v.get("vertex_type") == role and np.isfinite(values[i])]
        sizes = 8 + 20 * np.sqrt(values[indices] / max_pr)
        ax.scatter(coords[indices, 0], coords[indices, 1], s=sizes, marker=markers[role],
                   c=colors[role], edgecolors=BG, linewidths=0.25, alpha=0.92,
                   zorder=3, rasterized=True)
    legend = [
        Line2D([0], [0], marker=markers[role], color="none", markerfacecolor=colors[role],
               markeredgecolor="none", markersize=5, label=f"{role.title()} ({type_counts[role]:,})")
        for role in ("game", "genre", "publisher")
    ] + [
        Line2D([0], [0], color=BLUE, lw=1.4, label=f"has_genre ({rel_counts['has_genre']:,})"),
        Line2D([0], [0], color=PLUM, lw=1.4, label=f"published_by ({rel_counts['published_by']:,})"),
        Line2D([0], [0], color=DARK_SLATE, lw=1.0, marker=">", markersize=4, label="Arrowheads indicate direction on a readability sample"),
    ]
    ax.legend(handles=legend, loc="lower left", ncol=2, frameon=True, facecolor=BG,
              edgecolor=GRID, framealpha=0.96, fontsize=7.0, borderpad=0.55, handlelength=1.8)
    ax.set_aspect("equal", adjustable="datalim"); ax.margins(0.05); ax.axis("off")
    fig = ax.figure
    fig.suptitle("Steam metadata graph", x=0.5, y=0.975, fontsize=13, fontweight="bold", color=INK)
    fig.text(0.5, 0.925, f"Complete export · {len(vertices):,} vertices · {len(edges):,} directed relationships",
             ha="center", va="center", fontsize=8.5, color=DARK_SLATE)
    add_source_note(fig, "All source vertices and edges are plotted; seeded force-directed positions use an undirected projection only for layout.")
    save_figure(fig, "FigC_Metadata_Graph")


def figure_community_sizes(community_sizes):
    fig, ax = plt.subplots(figsize=(7.16, 4.25))
    for group, label, color, marker in [
        ("behavioral", "Directed (29 communities)", BLUE, "o"),
        ("reciprocal_behavioral", "Reciprocal (17 communities)", BURGUNDY, "s"),
    ]:
        values = sorted(community_sizes[group].values(), reverse=True)
        ranks = np.arange(1, len(values) + 1)
        ax.plot(ranks, values, color=color, marker=marker, markersize=3.4,
                linewidth=1.35, label=label)
    ax.set_yscale("log"); ax.set_ylim(1, 1000)
    ax.set_xlim(0.5, 29.5)
    ax.set_xticks([1, 5, 10, 15, 20, 25, 29])
    ax.set_xlabel("Community rank (descending by saved member count)")
    ax.set_ylabel("Vertices per community (log scale)")
    ax.set_title("Saved label-propagation community sizes", loc="left", fontweight="bold", pad=10)
    ax.grid(axis="y", color=GRID, linewidth=0.7, which="both")
    ax.spines[["top", "right"]].set_visible(False)
    ax.legend(frameon=False, loc="upper right")
    add_source_note(fig, "Community labels are saved GraphFrames IDs; numeric labels have no assigned semantic names.")
    fig.tight_layout(rect=(0.02, 0.08, 0.98, 0.94))
    save_figure(fig, "FigD_Community_Size_Distributions")


def ccdf(values):
    unique, counts = np.unique(np.asarray(values, dtype=float), return_counts=True)
    survival = np.cumsum(counts[::-1])[::-1] / float(len(values))
    return unique, survival


def figure_indegree(in_degrees):
    fig, ax = plt.subplots(figsize=(7.16, 4.25))
    series = [
        ("behavioral", "Directed", BLUE),
        ("reciprocal_behavioral", "Reciprocal", BURGUNDY),
    ]
    captions = []
    for group, label, color in series:
        values = in_degrees[group]
        x, y = ccdf(values)
        ax.step(x, y, where="post", color=color, linewidth=1.65,
                label=f"{label} · {len(values):,} saved rows")
        captions.append(f"{label.lower()} max={max(values):,}")
    ax.set_xscale("log"); ax.set_yscale("log")
    ax.set_xlim(1, 400); ax.set_ylim(0.0003, 1.1)
    ax.set_xlabel("Saved in-degree k (log scale; incoming edges per vertex)")
    ax.set_ylabel("Fraction of saved rows with in-degree ≥ k (log scale)")
    ax.set_title("In-degree skew and high-degree vertices", loc="left", fontweight="bold", pad=10)
    ax.grid(color=GRID, linewidth=0.65, which="both")
    ax.spines[["top", "right"]].set_visible(False)
    ax.legend(frameon=False, loc="upper right")
    add_source_note(fig, "Only stored non-null in-degree rows are plotted (directed: 2,490; reciprocal: 2,527); absent rows are not imputed as zero.")
    fig.tight_layout(rect=(0.02, 0.08, 0.98, 0.94))
    save_figure(fig, "FigE_In_Degree_Skew")


def figure_pagerank(pageranks):
    values = np.asarray(sorted(pageranks["behavioral"].values(), reverse=True), dtype=float)
    ranks = np.arange(1, len(values) + 1)
    fig, ax = plt.subplots(figsize=(7.16, 4.25))
    ax.plot(ranks, values, color=BLUE, linewidth=1.45)
    ax.scatter(ranks[::125], values[::125], s=12, color=BURGUNDY, zorder=3,
               edgecolors=BG, linewidths=0.3)
    ax.set_xscale("log"); ax.set_yscale("log")
    ax.set_xlabel("Vertex rank by saved PageRank (log scale)")
    ax.set_ylabel("Saved PageRank value (log scale)")
    ax.set_title("Behavioral directed graph: PageRank rank-size", loc="left", fontweight="bold", pad=10)
    ax.grid(color=GRID, linewidth=0.65, which="both")
    ax.spines[["top", "right"]].set_visible(False)
    ax.legend(handles=[Line2D([0], [0], color=BLUE, lw=1.5, label="All 2,527 saved PageRank values"),
                       Line2D([0], [0], marker="o", color="none", markerfacecolor=BURGUNDY, markeredgecolor="none", markersize=4, label="Every 125th rank highlighted")],
              frameon=False, loc="upper right")
    add_source_note(fig, "PageRank is the saved unweighted, topology-based GraphFrames metric; it is not personalized or weighted PageRank.")
    fig.tight_layout(rect=(0.02, 0.08, 0.98, 0.94))
    save_figure(fig, "FigF_PageRank_Rank_Size")


def metric_values(test, baseline):
    labels, pvals, bvals = [], [], []
    for k in (10, 20):
        for metric, pretty in [("precision", "Precision"), ("recall", "Recall"), ("ndcg", "NDCG")]:
            labels.append(f"{pretty}@{k}")
            pvals.append(float(test[str(k)][metric]))
            bvals.append(float(baseline[k][metric]))
    return labels, np.asarray(pvals), np.asarray(bvals)


def figure_metric_comparison(test, baseline):
    labels, pvals, bvals = metric_values(test, baseline)
    y = np.arange(len(labels))[::-1]
    fig, ax = plt.subplots(figsize=(7.16, 4.25))
    for yy, bv, pv in zip(y, bvals, pvals):
        ax.plot([bv, pv], [yy, yy], color=GRID, linewidth=2.2, zorder=1)
    ax.scatter(bvals, y, marker="o", s=34, color=BLUE, label="Shared-audience baseline", zorder=3)
    ax.scatter(pvals, y, marker="D", s=30, color=BURGUNDY, label="Probabilistic · α=0.6", zorder=4)
    for yy, bv, pv in zip(y, bvals, pvals):
        ax.annotate(f"{bv:.4f}", (bv, yy), xytext=(-4, 8), textcoords="offset points", ha="right", fontsize=7, color=BLUE)
        ax.annotate(f"{pv:.4f}", (pv, yy), xytext=(4, -10), textcoords="offset points", ha="left", fontsize=7, color=BURGUNDY)
    ax.set_yticks(y, labels)
    ax.set_xlim(0, 0.72); ax.set_ylim(-0.6, len(labels) - 0.4)
    ax.set_xlabel("Mean test metric (same 50,000 held-out users)")
    ax.set_title("Held-out recommendation metrics", loc="left", fontweight="bold", pad=10)
    ax.grid(axis="x", color=GRID, linewidth=0.7)
    ax.spines[["top", "right", "left"]].set_visible(False)
    ax.tick_params(axis="y", length=0)
    ax.legend(frameon=False, loc="upper center", bbox_to_anchor=(0.5, -0.14),
              ncol=2, fontsize=7.2)
    add_source_note(fig, "Descriptive results only; no confidence intervals or significance test are available in the saved evidence.")
    fig.subplots_adjust(left=0.15, right=0.98, top=0.90, bottom=0.24)
    save_figure(fig, "FigG_Baseline_vs_Probabilistic_Test_Metrics")


def figure_ndcg(test, baseline):
    ks = [10, 20]
    bvals = [float(baseline[k]["ndcg"]) for k in ks]
    pvals = [float(test[str(k)]["ndcg"]) for k in ks]
    x = np.arange(2); width = 0.32
    fig, ax = plt.subplots(figsize=(6.9, 4.15))
    b = ax.bar(x - width / 2, bvals, width, color=BLUE, label="Shared-audience baseline")
    p = ax.bar(x + width / 2, pvals, width, color=BURGUNDY, label="Probabilistic · α=0.6")
    ax.set_xticks(x, ["NDCG@10", "NDCG@20"])
    ax.set_ylim(0, 0.56)
    ax.set_ylabel("Mean NDCG (0–1)")
    ax.set_title("NDCG on the common held-out test population", loc="left", fontweight="bold", pad=10)
    ax.grid(axis="y", color=GRID, linewidth=0.7); ax.set_axisbelow(True)
    ax.spines[["top", "right"]].set_visible(False)
    ax.bar_label(b, labels=[f"{x:.4f}" for x in bvals], padding=3, fontsize=8)
    ax.bar_label(p, labels=[f"{x:.4f}" for x in pvals], padding=3, fontsize=8)
    ax.legend(frameon=False, loc="upper left")
    add_source_note(fig, "Both methods evaluated 50,000 users with the same documented held-out pair exclusion; α was selected on validation only.")
    fig.tight_layout(rect=(0.02, 0.08, 0.98, 0.94))
    save_figure(fig, "FigH_NDCG_Test_Comparison")


def figure_improvements(test, baseline):
    labels, pvals, bvals = metric_values(test, baseline)
    absolute_pp = (pvals - bvals) * 100
    relative = (pvals - bvals) / bvals * 100
    y = np.arange(len(labels))[::-1]
    fig, (left, right) = plt.subplots(1, 2, figsize=(7.16, 4.25), sharey=True, gridspec_kw={"wspace": 0.22})
    for ax, values, xlabel, title, color in [
        (left, absolute_pp, "Absolute change (percentage points)", "Absolute", BLUE),
        (right, relative, "Relative change (%)", "Relative", BURGUNDY),
    ]:
        ax.barh(y, values, height=0.58, color=color, alpha=0.9)
        ax.set_title(title, loc="left", fontweight="bold", pad=8)
        ax.set_xlabel(xlabel)
        ax.grid(axis="x", color=GRID, linewidth=0.65); ax.set_axisbelow(True)
        ax.spines[["top", "right", "left"]].set_visible(False)
        ax.tick_params(axis="y", length=0)
        ax.set_xlim(0, float(max(values) * 1.30))
        for yy, val in zip(y, values):
            ax.text(val + max(values) * 0.025, yy, f"+{val:.3f}" if ax is left else f"+{val:.2f}%",
                    va="center", ha="left", fontsize=7.3, color=INK)
    left.set_yticks(y, labels)
    fig.suptitle("Saved test-metric improvement over shared-audience baseline", x=0.5, y=0.99,
                 fontsize=11.5, fontweight="bold", color=INK)
    add_source_note(fig, "Deltas are descriptive on the shared 50,000-user test split; no uncertainty or significance estimate is available.")
    fig.subplots_adjust(left=0.12, right=0.98, top=0.82, bottom=0.18, wspace=0.22)
    save_figure(fig, "FigI_Test_Metric_Improvement_Summary")


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    evidence = load_and_validate()
    centrality = evidence["centrality"]
    pagerank = {
        group: {str(row["id"]): row["pagerank"]["pagerank"]
                for row in centrality[group]["vertices"]
                if row.get("pagerank") is not None and row["pagerank"].get("pagerank") is not None}
        for group in ("behavioral", "reciprocal_behavioral", "metadata")
    }
    figure_network_behavioral(evidence["graph_data"]["behavioral"], pagerank["behavioral"], reciprocal=False)
    figure_network_behavioral(evidence["graph_data"]["reciprocal_behavioral"], pagerank["reciprocal_behavioral"], reciprocal=True)
    figure_metadata(evidence["graph_data"]["metadata"], pagerank["metadata"], evidence["metadata_types"], evidence["metadata_rels"])
    figure_community_sizes(evidence["community_sizes"])
    figure_indegree(evidence["in_degrees"])
    figure_pagerank(pagerank)
    figure_metric_comparison(evidence["test"], evidence["baseline"])
    figure_ndcg(evidence["test"], evidence["baseline"])
    figure_improvements(evidence["test"], evidence["baseline"])
    print("VALIDATION=PASS")
    print("Graph count, metadata type/relation, community membership, reverse-edge, baseline, recovery, comparison CSV, and final-summary checks passed.")
    print(f"Figures written to: {OUT}")


if __name__ == "__main__":
    main()
