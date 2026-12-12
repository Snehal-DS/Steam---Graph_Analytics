# B2 — Dual-Graph Schema

## 1. Scope

The two graphs have different meanings. They should be stored, validated and explained separately. They may share AppID-based game vertices, but they are not one homogeneous network.

## 2. Graph 1 — Metadata graph from L2

### Vertices

| Vertex type | ID pattern | Label | Source |
|---|---|---|---|
| Game | `game:<AppID>` | Game name | L2 `app_id`, `name` |
| Genre | `genre:<SHA-256(normalized value)>` | Original display value | L2 `genres: array<string>` |
| Publisher | `publisher:<SHA-256(normalized value)>` | Original display value | L2 `publishers: array<string>` |

### Edges

| Source | Destination | Relationship | Direction |
|---|---|---|---|
| Game | Genre | `has_genre` | Game → genre |
| Game | Publisher | `published_by` | Game → publisher |

The recorded L2 set has 2,238 distinct AppIDs. The work log reports 229 games without genres and 32 without publishers. Use the actual L2 fields only.

### Entity normalization

The supplied builder:

1. Explodes the source arrays.
2. Trims leading/trailing whitespace.
3. Uses lowercased trimmed text as the identity key.
4. Uses SHA-256 as a stable entity ID.
5. Retains one source display value as the label.
6. Does not split publisher values on commas.

Case variants may collapse to one identity. If the team wants case-sensitive entity identity, change and document the normalization rule before executing.

### Exclusions

- No developer node is created. The L2 schema does not confirm a developer field.
- `metadata_attr_1`, `metadata_attr_2`, and `metadata_attr_3` remain uninterpreted.
- Do not add categories or companies from FronkonGames to this graph without a verified, explicit join design.
- Do not create a dense game-game similarity graph from every shared genre or publisher.

## 3. Graph 2 — Behavioural game graph from Student A's shared-audience pairs

### Source

`data/processed/shared_audience_baseline_v1/top_shared_audience_game_pairs_parquet`

The work log reports 125,062 retained directed relationships, based on a deterministic sample of 100,302 users and 2,436,484 sampled interactions, with up to 50 related games retained per source game.

### Required edge fields

| Standard field in Student B output | Meaning | Must be mapped from actual Student A schema |
|---|---|---|
| `src` | `game:<source AppID>` | `columns.edge_src` |
| `dst` | `game:<destination AppID>` | `columns.edge_dst` |
| `weight` | Equation-1 shared-audience score | `columns.edge_weight` |
| `source_rank` | Optional edge rank | `columns.edge_rank` if it exists |

The edge Parquet schema is not in the work log or attached archive. Inspect it and a sample before setting the mappings. The configured source and destination values are expected to be numeric AppIDs, not display names.

### Mandatory validation

- No null or non-numeric endpoint IDs.
- No self-loops unless the source semantics explicitly require them.
- No null, NaN or infinite weights.
- The recorded Equation-1 values should lie in `[0, 0.5]`.
- No duplicate directed pairs unless duplicates are meaningful and aggregated deliberately.
- Check whether every directed pair has its reverse pair.
- Check whether every endpoint has an L2 metadata record. Report unmatched endpoints rather than silently dropping them.
- Record source sampling and top-50 pruning.

Do not infer bidirectionality from a script summary alone. Student A's work log describes bidirectional relationships, but the Parquet output must still be inspected and validated.

## 4. Relationship between the graph and L3

L1/L2 share 2,238 AppIDs. L1/L3 and L2/L3 each share only two AppIDs. Therefore L3 cannot be used as a broad feature source for these graphs. Keep it separate unless a new aligned source passes an AppID coverage and temporal-validity audit.

## 5. Expected file format

GraphFrames expects:

- Vertices DataFrame with a unique, non-null `id` column.
- Edges DataFrame with non-null `src` and `dst` values that reference vertex IDs.

Student B outputs use `vertices_parquet` and `edges_parquet` folders. The IDs are strings with type prefixes to prevent collisions between game, genre and publisher entities.
