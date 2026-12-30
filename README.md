# Cegitsu

Pure C++20 CPU-only B-Rep CAD kernel & semantic MCP server (`v0.2.7`), engineered for agentic CAD workflows with zero runtime external kernel dependencies.

## Honest Exactness Guarantee

Every B-Rep modeling operation is gated by an independent `ExactOracle` (`1e-5 mm` everyday default; configurable 5-tier `sync_tol_mm` in `[1e-6, 1e-2] mm` with `measured` `max_sync_err_mm`, `tolerance_tier`, `recommended_band`, and `strict_passed` provenance) and a single-use `ExactCertificate`. Topological invariants (closed 2-manifold, Euler-Poincaré, no self-intersection) are never relaxed.

- **Global Cavity Boolean Self-Trimming & Structured Cusp Diagnostics (`v0.2.2`)**: `step_shell` handles colliding non-adjacent holes, coaxial stepped counterbores, and thin seal lips via coaxial planar D-split cavity Boolean self-trimming (`2.16e-8 mm` sync precision, OCCT `BRepCheck` valid), `$C^1$` knot-preserving freeform BSpline offsets, and structured `INV_SHELL_CURVATURE_CUSP` diagnostics reporting exact `face #<id>` and `min_curvature_radius_mm < |thickness_mm|`. Standalone `cegitsu selftest-phase8-step3` and `selftest-phase8-step4` also run self-contained with zero external fixture files.
- **Topological Planar Loop Continuity, Parallel Viewer Meshing & Anti-Abuse Provenance (`v0.2.3`)**: Planar face loading anchors 2D trim rings at shared topological `VERTEX_POINT`s with affine-invariant B-spline point projection and true `$C^0$` tangent-angle corner bracketing. All CLI subcommands surface full `StepLoadReport::error` diagnostics, and `cegitsu export-viewer-mesh` combines `cpu_parallel_for` multi-threaded tessellation, buffered parallel numeric serialization, and post-audit 3D-metric (`1`–`15 µm`) UV trim decimation (`1,331`-face `Body.step` meshed in `1.39 s`, `282,214` triangles, `0` empty faces) while stamping explicit `healed` and `sync_tol_mm` provenance (`--heal-ssi` opt-in for viewer export; full `ExactOracle` certification unchanged across all modeling/worker gates).
- **Spatial ROI Metrology, Cross-Face Section Loops, Assembly Witnesses & Analytic `step_tube` (`v0.2.4`)**:
  - `inspect_brep` supports 3D AABB spatial ROI filtering (`bbox`), `surface_kinds`, `min_area_mm2` / `max_area_mm2`, `face_ids`, `max_faces` (`total_matching_faces`, `truncated`), and compact `include_edges=false` default while always auditing global `ExactOracle` invariants and `stats` across the full unfiltered model (1:1 0-based `face_id` / `edge_id` match with `export-viewer-mesh`).
  - `slice_svg` makes `svg_out_path` optional, supports single-audit multi-plane `coords_mm`, and welds cross-face section segments into closed 2D `loops` reporting `bbox_2d`, `width_mm`, `height_mm`, `area_mm2`, `perimeter_mm`, `centroid_2d`, `is_hole`, `parent_loop_id`, `net_area_mm2`, and `face_ids`.
  - `audit_assembly` prioritizes zero-gap `TOUCHING` over `DANGER_BAND`, returns exact 3D witness coordinates (`closest_point_a`, `closest_point_b`, `midpoint_mm`, 0-based `face_id_a` / `face_id_b`) and `closest_non_touching_pair`, prunes clear AABB pairs above 12 parts (`include_clear`, `query_pairs`), and supports in-memory `translate_mm` and `density_g_cm3` mass/bounds rollup (`total_volume_mm3`, `total_mass_g`, `assembly_bbox_min`, `assembly_bbox_max`).
  - New 33rd MCP tool `step_tube` (`cegitsu step-tube`, Feature DAG `op: "tube"`) sweeps solid or hollow (`inner_radius_mm`) circular tubes along rounded 3D polylines (`bend_radius_mm`, `corner_radii_mm`, `closed`) and $G^1$ 3D biarc helical springs (`helix`) using exact analytic `Cylinder` / `Torus` / `Plane` carriers (`<= 1e-6 mm` strict `ExactOracle` + Pappus-Guldinus volume postcondition, returning `centerline_length_mm` and `tube_outer` / `tube_inner` / `tube_start_cap` / `tube_end_cap` semantic tags).
- **Constrained Convex-Clipped B-Spline Viewer Tessellation & Periodic Isoline Sheet Continuity (`v0.2.5`)**:
  - Periodic B-spline (`u_closed` / `v_closed`) boundary isolines unwrap continuously to `prev_he_end` across seam crossings (`StepCarrierSet::try_build_exact_isoline_pcurve_2d`), and non-winding periodic trim loops recenter onto the carrier's fundamental domain (`align_loop_sheet`), eliminating false periodic-wrap tears and straight cutaway chords on closed multi-span B-spline shells (`Body.step` rear skirt max chord `40.78 mm -> 3.38 mm`, max 3D surface sagitta `3.19 mm -> 0.0176 mm`, `edge 258` boundary gap `0.388 mm -> 0.0095 mm`).
  - `cegitsu export-viewer-mesh` decomposes all curved-face UV domains (`rings.size() >= 1`, including notched single loops and nested islands/holes) via sector-disambiguated hole bridging and reflex-grid ear-clipping before binary-searched convex triangle-cell clipping over a knot-seeded, 3D chord-sagitta (`5`–`20 µm`) & normal-deflection adaptive `(u_grid, v_grid)` with `1 µm` spatial seam/pole vertex welding (`RMB.step` `43,952` triangles in `0.26 s` and `1,331`-face `Body.step` `332,995` triangles in `1.43 s`, `0` empty faces, `0` duplicate or overhanging exterior triangles).
- **Polar Blow-Up Periodic Unfolding & Self-Seam Carrier Healing (`v0.2.6`)**:
  - Periodic surfaces with collapsed metric-pole fibers (`Sphere`, `Cone`, `Revolution`, and polar-collapsed periodic `BSpline` / `Offset` carriers, tested via metric degeneracy plus 3D periodic fiber collapse) unfold self-seam turnarounds (`+-P`), multi-meridian polar corners (`lunes`, `octants`, `3*pi/2` reflex sectors), interior pole-crossing curves, and subdivided polar blow-up segments into closed, non-wrapping oriented UV domains, preserving lifted longitudes across 8-point Gauss-Legendre moment quadrature (`mass_props`), viewer tessellation (`export-viewer-mesh`), periodic meridian splitting (`step_boolean`), watertight 2-manifold STL export (`export_stl`), and inward-probed seamless single-ring polar caps.
  - `heal_transverse_edges_krawczyk` snaps single-carrier off-surface pole vertices and projects self-seam (`adjacent_faces == [fid, fid]`) 3D curves onto their exact surface carriers while preserving 5-tier `active_sync_tol_scale` early-exit thresholds (single-face `SPHERICAL_SURFACE` `R = 0.625 mm` `B35_spacer.step`: sync error healed `2.418e-6 mm -> 6.40e-9 mm`, `volume_mm3 = 1.0226538585904361`, `surface_area_mm2 = 4.9087385212340413`, `4,996` unhealed / `5,684` healed viewer triangles, `308`-triangle watertight certified STL with `0` boundary / non-manifold edges).
- **Knot-Scale-Invariant 3D Metric UV Chart & Planar Arrangement Trim Uncrossing (`v0.2.7`)**:
  - Non-planar viewer tessellation (`cegitsu export-viewer-mesh`) tightens parameter bounds to actual loop extents, welds non-seam/non-pole shared topological `VERTEX_POINT` endpoint samples (`<= 1e-5 mm`) on its private post-audit copy, maps UV trim loops into an affine-knot-invariant 3D physical-millimeter `(U, V)` chart (`ViewerChart`), and guards `join_viewer_corners` against `n == 4` opposite-edge collapse (`1.13e-4 mm^2` micro-triangle B-spline face produces identical `7`-triangle meshes across `[0, 14] x [0, 1]`, `[0, 1000] x [0, 1000]`, and `[-250, -249.99] x [1e-4, 2e-4]` knot domains with `< 1.5e-11 mm^2` area drift while keeping `ExactOracle` pre-audit completely untouched).
  - `ViewerArrangement` resolves sub-micron non-adjacent grazing pinches, T-junction touches, and self-overlapping trim loops in external `PCURVE`-free STEP exports via sweep-line segment splitting, exact midpoint ray-cast left-winding classification (`W > 0`), twin interior half-edge cancellation, and planar face-cycle boundary extraction (`820`–`923`-face MouseShellLab freeform shells: `face 306` `0.50 µm` non-adjacent B-spline pinch `1,307` triangles and `face 430` / `face 218` micro-faces `7` triangles each, `159,017`–`186,154` total triangles, `0` empty faces).

## 5-Tier Geometric Sync Tolerance (Agent-Selectable via MCP)

AI agents can dynamically switch `sync_tol_mm` (and `tolerance_mode`) across all 30 geometric MCP tools depending on the task (everyday precision/speed balance, fast external STEP import, or draft exploration):

| `sync_tol_mm` | Tier (`tolerance_tier`) | Recommendation / Use Case |
| --- | --- | --- |
| `1e-6` (`1 nm`) | `min_not_recommended` | 非推奨・最小（Minimum floor / legacy `strict`; heavy spline healing, for benchmark verification only） |
| **`1e-5` (`10 nm`)** | **`recommended` (Default)** | **普段使い用・最小（Everyday recommended min, default `standard`; Parasolid-grade precision）** |
| **`1e-4` (`0.1 µm`)** | **`recommended`** | **普段使い用・最大（Everyday recommended max; fast external STEP import, OCCT-grade precision）** |
| `1e-3` (`1 µm`) | `fast_not_recommended` | 非推奨・最速（Fastest draft exploration, `tolerant` default; not recommended for final output） |
| `1e-2` (`10 µm`) | `max_not_recommended` | 非推奨・最大（Hard ceiling for rescuing noisy external STEP files; `> 1e-2` is rejected） |

- `recommended_band`: `[1e-5, 1e-4] mm`
- Values `> 1e-2 mm` or `< 1e-6 mm` are rejected by the oracle gate.
- Measured speedup at everyday default `1e-5 mm` vs legacy `1e-6 mm`: `3.33x` faster Parasolid-grade STEP import (`64.98 ms -> 19.54 ms`) and `2.21x`–`2.67x` faster NURBS rolling-ball fillet (`65.78 ms -> 29.73 ms` at `1e-5 mm`, `24.65 ms` at `1e-4 mm`).

## Supported Platforms

- `darwin-arm64` (macOS 12+)
- `darwin-x86_64` (macOS 12+)
- `linux-x86_64`
- `windows-x86_64` (`cegitsu.exe`)
- Python `>= 3.9` (stdlib only, zero PyPI deps)

## Quick Start

### 1. Run directly via `uvx` (zero install)

```bash
uvx --from git+https://github.com/tokiryo/cegitsu cegitsu-mcp
```

### 2. Install as a persistent tool via `uv`

```bash
uv tool install git+https://github.com/tokiryo/cegitsu
cegitsu install
cegitsu mcp
```

### 3. Clone and run from source

```bash
git clone https://github.com/tokiryo/cegitsu.git && cd cegitsu && python3 -m cegitsu install && python3 mcp/cegitsu_mcp_server.py
```

## Transport Modes & `p3cad` Integration

### 1. stdio JSON-RPC 2.0 MCP

```bash
cegitsu-mcp
```

Exposes all 33 MCP tools over standard input/output for MCP clients.

### 2. HTTP `/mcp` + Viewer Mesh Bridge

```bash
cegitsu-mcp --http --host 127.0.0.1 --port 8983
```

Readiness JSON emitted on startup:

```json
{"ready": true, "server": "cegitsu-mcp", "host": "127.0.0.1", "port": 8983, "origin": "http://127.0.0.1:8983", "mcpUrl": "http://127.0.0.1:8983/mcp"}
```

Available HTTP endpoints:

- `GET /health` (`/api/health`)
- `POST /mcp`
- `POST /api/export-viewer-mesh`

### 3. Direct Native CLI Tessellation

```bash
cegitsu export-viewer-mesh --in part.step --out mesh.json
```

Outputs `"format": "cegis-viewer-mesh-v1"` containing `"healed"` and `"sync_tol_mm"` provenance alongside `positions`, `normals`, `indices`, `faces` (with `semantic_tags`), `edges`, `bbox_min`, and `bbox_max` in `mm` / `deg` (with optional `--heal-ssi`), compatible with [`p3cad`](https://github.com/tokiryo/p3cad).

## 33 MCP Tools Overview

### 1. Inspection, Semantic Tagging & Diagnostics
- `inspect_brep`
- `tag_entities`
- `select_entities`
- `diagnose_brep`

### 2. Constraint-First Modeling, DAG & Recipes
- `cut_clearance_opening`
- `place_feature_avoiding`
- `fillet_max_feasible`
- `boolean_feature_constrained`
- `check_danger_band`
- `run_feature_dag`
- `run_recipe`

### 3. Core STEP B-Rep & Sheet Operations
- `step_roundtrip`
- `step_extrude`
- `step_transform`
- `step_chamfer`
- `step_fillet`
- `step_boolean`
- `step_shell`
- `step_extract_sheet`
- `step_offset_sheet`
- `step_thicken`
- `step_split_body`
- `step_tube`
- `step_loft`
- `step_patch`

### 4. Analysis, Export & Project Registry
- `ray_probe`
- `slice_svg`
- `mass_props`
- `audit_assembly`
- `export_stl`
- `list_projects`
- `get_version_detail`
- `list_viewer_comments`

## Environment Variables

- `CEGITSU_BIN`: Override path to the native `cegitsu` binary.
- `CEGITSU_CACHE_DIR`: Directory for downloaded/cached native engine binaries.
- `CEGITSU_RUNS_DIR`: Directory for intermediate STEP/mesh artifacts and run logs.
- `CEGITSU_MCP_HOST`: Default HTTP bind host for `cegitsu-mcp --http`.
- `CEGITSU_MCP_PORT`: Default HTTP bind port for `cegitsu-mcp --http`.

## License

MIT License + Cegitsu Precompiled Engine Binary License ([`LICENSE`](LICENSE)).
