# Student B Steam Graph Explorer

A local, browser based graph explorer over the verified JSON exports in `../data/`. It uses a small Canvas renderer and has no external libraries, CDN requests, build step, server side component, or connection to the source Parquet files. All files are served locally; the server is only needed because browsers restrict `fetch()` from `file://` pages.

## Launch

From `reports/final_submission_evidence/graph_visualizations/` in PowerShell (the parent of this app folder):

```powershell
python -m http.server 8766 --bind 127.0.0.1
```

Open `http://127.0.0.1:8766/interactive/` in a current Chrome or Edge. Serving from the parent directory makes both `interactive/` and sibling `data/` available, which the app needs for its relative fetch paths. The app uses Fetch, Canvas 2D, and `DecompressionStream('gzip')` to read full graph, community and centrality exports. The server does not execute Spark or write to the exports.

## Interactions

- Switch between the directed behavioral, reciprocal behavioral, and metadata graphs.
- Search full vertex IDs, names, and AppIDs. Suggestions are drawn from the saved overview; full search opens the matching node's one-hop view.
- Select a node to inspect its identity, available centrality, saved community label, and direct neighbors. Use **Expand +1 hop** for a larger induced neighborhood.
- Explore a saved numeric community and select actual member nodes. Community views include actual members plus overview context and are capped at 600 displayed nodes.
- Drag nodes or the canvas, scroll to zoom, use fit/reset, choose deterministic force/radial/grid layouts, toggle labels/edges/animation, change node sizing, and reduce displayed edge density. Force layout starts from stable ID-based positions and follows the saved graph connections; it does not assign fabricated clusters.
- Use **Presentation mode** to expand the canvas while keeping graph switching, search, the legend, and node inspection available.
- Review five saved test-recovery recommendation examples. User IDs and test labels are not displayed; names are resolved through the compact candidate-title lookup.

## Data and limits

The app starts from the labeled 150 vertex induced visualization subsets. It fetches `*_graph_full.json.gz` only for full-graph search, node neighborhoods, and community exploration, then builds adjacency in the browser. A compact graph overview distinguishes verified full graph totals from currently rendered counts. The graph edges rendered in expanded views are induced among displayed vertices. Edge-density control deterministically retains higher-weight behavioral edges; metadata relationships have no weight and retain source order. In the directed view arrows are directional. In the reciprocal view synthesized reverse edges are dashed, thinner, and plum colored when their saved marker is true.

Community labels are opaque saved GraphFrames labels; colors distinguish label IDs with a stable blue, burgundy, plum, and slate mapping, not semantic categories or sentiment. Node size uses saved PageRank or degree values, according to the control. PageRank and degree values are saved topology metrics. Missing centrality is shown as unavailable, never inferred as zero. Metadata vertices use distinct colors and shapes for games, genres, and publishers; edge colors and the legend show the saved `has_genre` and `published_by` relationships. Recommendation scores come from the saved model ranking and sampled-candidate design; they are not calibrated population play probabilities. The displayed rows are saved test-recovery rankings without test labels. The compact `recommendation_game_catalog.json` contains only the recommended candidate AppIDs and names, not user data. The full data exports and their provenance/count verification are documented in `../data/README.md` and `../data/verification_report.json`.

This is a lightweight explorer, not a full graph-analysis environment. Neighborhood traversal is complete in the loaded graph, but the visual display truncates above 600 nodes to keep the browser responsive. Browser memory requirements depend on the graph and device.
