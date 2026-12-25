# Cegitsu

**Certified Exact B-Rep CAD Kernel & Semantic/Constraint MCP Engine** (`cegitsu`, derived from `CEGIS` × `誠実 [Seijitsu]`).

Cegitsu is a standalone B-Rep CAD kernel and Model Context Protocol (MCP) server with zero external CAD kernel runtime dependencies. A single self-contained, precompiled native C++20 binary (`darwin-arm64`, `darwin-x86_64`, `linux-x86_64`, `windows-x86_64`) is distributed via [GitHub Releases](https://github.com/tokiryo/cegitsu/releases) with automatic first-run download and SHA-256 verification.

- **Honest Exactness Guarantee**: Every B-Rep modeling operation is gated by an independent `ExactOracle` (`<= 1e-6 mm` strict geometric sync tolerance by default; optional `tolerant` mode capped at `<= 1e-2 mm` with `strict_passed` provenance) and a single-use `ExactCertificate`.

> **日本語概要**: Cegitsu は外部 CAD カーネルに依存しない純血 C++20 製の厳密 B-Rep CAD カーネル＆セマンティック／制約ベース MCP エンジンです。コンパイル不要で、初回実行時に GitHub Releases から対応 OS 向けのネイティブバイナリを自動取得・SHA-256 検証してすぐに利用できます。

---

## Supported Platforms

- **macOS Apple Silicon** (`darwin-arm64`, macOS 12+)
- **macOS Intel** (`darwin-x86_64`, macOS 12+)
- **Linux x86_64** (`linux-x86_64`, static C++ runtime)
- **Windows x86_64** (`windows-x86_64`, standalone `cegitsu.exe`, zero external DLLs)
- **Python `>= 3.9`** (standard library only, zero PyPI dependencies)

---

## Quick Start (Zero Compilation Required)

> **クイックスタート**: ビルドや pip 依存の追加は不要です。`uvx` / `uv` またはシステム標準の `python3` だけで即座に起動できます。

1. **Run directly via `uvx` (stdio MCP)**:

   ```bash
   uvx --from git+https://github.com/tokiryo/cegitsu cegitsu-mcp
   ```

2. **Install CLI & MCP globally via `uv`**:

   ```bash
   uv tool install git+https://github.com/tokiryo/cegitsu
   cegitsu install
   cegitsu mcp
   ```

3. **Or clone & run with system `python3` (zero `pip` / `uv` required)**:

   ```bash
   git clone https://github.com/tokiryo/cegitsu.git
   cd cegitsu
   python3 -m cegitsu install
   python3 mcp/cegitsu_mcp_server.py
   ```

---

## Transport Modes & `p3cad` Integration

### 1. stdio JSON-RPC 2.0 MCP (default)

- **Server name**: `cegitsu-mcp` (32 tools)
- **Command**: `cegitsu-mcp` (or `python3 /path/to/cegitsu/mcp/cegitsu_mcp_server.py`)

### 2. HTTP `/mcp` + Viewer Mesh Bridge (`--http`)

```bash
cegitsu-mcp --http --host 127.0.0.1 --port 8983
```

At startup, the server prints a single-line JSON readiness banner:

```json
{"ready": true, "server": "cegitsu-mcp", "host": "127.0.0.1", "port": 8983, "origin": "http://127.0.0.1:8983", "mcpUrl": "http://127.0.0.1:8983/mcp"}
```

**Endpoints**:

- `GET /health` (`/api/health`)
- `POST /mcp` (JSON-RPC 2.0 MCP over HTTP)
- `POST /api/export-viewer-mesh` (`{"step_path": "/abs/path/part.step"}` -> returns `{"ok": true, "mesh": {..., "format": "cegis-viewer-mesh-v1"}, "audit": {...}}`)

### 3. Direct Native CLI Tessellation (`cegis-viewer-mesh-v1`)

```bash
cegitsu export-viewer-mesh --in part.step --out mesh.json
```

Emits `"format": "cegis-viewer-mesh-v1"` (`positions`, `normals`, `indices`, `faces` [with `semantic_tags`], `edges`, `bbox_min`, `bbox_max` in `mm` / `deg`), compatible out-of-the-box with [`p3cad`](https://github.com/tokiryo/p3cad) even without Plasticity running.

---

## 32 MCP Tools Overview

1. **Semantic Tags, Relational Selectors & Diagnostics**
   - `inspect_brep`, `tag_entities`, `select_entities`, `diagnose_brep`
2. **Constraint-First Operations & Declarative Feature DAG**
   - `cut_clearance_opening`, `place_feature_avoiding`, `fillet_max_feasible`, `boolean_feature_constrained`, `check_danger_band`, `run_feature_dag`, `run_recipe`
3. **Exact Solid & Surface B-Rep Modeling**
   - `step_roundtrip`, `step_extrude`, `step_transform`, `step_chamfer`, `step_fillet`, `step_boolean`, `step_shell`, `step_extract_sheet`, `step_offset_sheet`, `step_thicken`, `step_split_body`, `step_loft`, `step_patch`
4. **Spatial Probes, Assembly Audit, Watertight STL & Project Registry**
   - `ray_probe`, `slice_svg`, `mass_props`, `audit_assembly`, `export_stl`, `list_projects`, `get_version_detail`, `list_viewer_comments`

---

## Environment Variables

| Variable | Description |
| --- | --- |
| `CEGITSU_BIN` | Override path to the native `cegitsu` executable |
| `CEGITSU_CACHE_DIR` | Directory used to cache downloaded release binaries |
| `CEGITSU_RUNS_DIR` | Working/output directory for modeling runs and artifacts |
| `CEGITSU_MCP_HOST` | Default bind host for `--http` mode |
| `CEGITSU_MCP_PORT` | Default bind port for `--http` mode |

---

## License

- **MIT License**: Python MCP server, SDK, Feature DAG, and adapters.
- **Cegitsu Precompiled Engine Binary License**: See [`LICENSE`](LICENSE).
