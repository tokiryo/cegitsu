#!/usr/bin/env python3
"""Declarative Feature DAG Engine with Content-Addressed Incremental Caching.

Evaluates parameterized CAD feature DAGs (`params` + `nodes` + `outputs`),
substituting `$param` and safe `${expr}` arithmetic expressions, topologically
ordering nodes with cycle detection, reusing cached ExactOracle-certified AP242
STEP outputs (including embedded persistent `semantic_tags` on faces/edges) for
unchanged upstream subgraphs, and rebuilding only dirty downstream nodes in a
single in-memory `run_recipe` execution.
"""

from __future__ import annotations

import ast
import copy
import hashlib
import json
import math
import re
import shutil
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple, Union


DAG_CACHE_SCHEMA_VERSION = "cegis-dag-cache-v2"
_EXPR_TOKEN_RE = re.compile(r"\$\{([^}]+)\}")
_NODE_REF_PREFIX = "@node:"


class FeatureDagError(ValueError):
    """Raised on malformed DAG definitions, cycles, or undefined parameter/node references."""


def _eval_safe_arith_ast(node: ast.AST, params: Dict[str, Any]) -> Union[int, float]:
    if isinstance(node, ast.Expression):
        return _eval_safe_arith_ast(node.body, params)
    if isinstance(node, ast.Constant) and isinstance(node.value, (int, float)) and not isinstance(node.value, bool):
        val = float(node.value) if isinstance(node.value, float) else int(node.value)
        if not math.isfinite(float(val)):
            raise FeatureDagError("Non-finite numeric constant in parameter expression")
        return val
    if isinstance(node, ast.Name):
        if node.id not in params:
            raise FeatureDagError(f"Undefined parameter '${{{node.id}}}' in expression")
        raw = params[node.id]
        if isinstance(raw, bool) or not isinstance(raw, (int, float)):
            raise FeatureDagError(f"Parameter '{node.id}' in arithmetic expression must be numeric (got {type(raw).__name__})")
        if not math.isfinite(float(raw)):
            raise FeatureDagError(f"Parameter '{node.id}' is not finite")
        return raw
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, (ast.UAdd, ast.USub)):
        operand = _eval_safe_arith_ast(node.operand, params)
        return +operand if isinstance(node.op, ast.UAdd) else -operand
    if isinstance(node, ast.BinOp) and isinstance(node.op, (ast.Add, ast.Sub, ast.Mult, ast.Div)):
        left = _eval_safe_arith_ast(node.left, params)
        right = _eval_safe_arith_ast(node.right, params)
        if isinstance(node.op, ast.Add):
            res = left + right
        elif isinstance(node.op, ast.Sub):
            res = left - right
        elif isinstance(node.op, ast.Mult):
            res = left * right
        else:
            if float(right) == 0.0:
                raise FeatureDagError("Division by zero in parameter expression")
            res = float(left) / float(right)
        if not math.isfinite(float(res)):
            raise FeatureDagError("Arithmetic overflow in parameter expression")
        return res
    raise FeatureDagError(f"Unsupported syntax '{type(node).__name__}' in parameter expression (only +,-,*,/ allowed)")


def resolve_dag_parameters(value: Any, params: Dict[str, Any]) -> Any:
    """Recursively resolve `$param` (typed) and `${expr}` (safe arithmetic / string interpolation)."""
    if isinstance(value, dict):
        return {k: resolve_dag_parameters(v, params) for k, v in value.items()}
    if isinstance(value, list):
        return [resolve_dag_parameters(v, params) for v in value]
    if not isinstance(value, str):
        return value

    stripped = value.strip()
    if stripped.startswith("$") and not stripped.startswith("${"):
        pname = stripped[1:]
        if pname and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", pname):
            if pname not in params:
                raise FeatureDagError(f"Undefined parameter '${pname}'")
            return copy.deepcopy(params[pname])

    full_expr = re.fullmatch(r"\$\{([^}]+)\}", stripped)
    if full_expr:
        expr_src = full_expr.group(1).strip()
        if expr_src in params:
            return copy.deepcopy(params[expr_src])
        parsed = ast.parse(expr_src, mode="eval")
        return _eval_safe_arith_ast(parsed, params)

    if "${" in value:
        def _repl(match: re.Match[str]) -> str:
            expr_src = match.group(1).strip()
            if expr_src in params and not isinstance(params[expr_src], (dict, list)):
                return str(params[expr_src])
            parsed = ast.parse(expr_src, mode="eval")
            return str(_eval_safe_arith_ast(parsed, params))

        return _EXPR_TOKEN_RE.sub(_repl, value)

    return value


def _collect_node_refs(value: Any, out_refs: Set[str]) -> None:
    if isinstance(value, dict):
        for k, v in value.items():
            if k == "id":
                continue
            _collect_node_refs(v, out_refs)
    elif isinstance(value, list):
        for elem in value:
            _collect_node_refs(elem, out_refs)
    elif isinstance(value, str) and value.startswith(_NODE_REF_PREFIX):
        ref_id = value[len(_NODE_REF_PREFIX):].strip()
        if not ref_id:
            raise FeatureDagError("Empty '@node:' dependency reference")
        out_refs.add(ref_id)


def _rewrite_node_refs_to_handles(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: (v if k == "id" else _rewrite_node_refs_to_handles(v)) for k, v in value.items()}
    if isinstance(value, list):
        return [_rewrite_node_refs_to_handles(elem) for elem in value]
    if isinstance(value, str) and value.startswith(_NODE_REF_PREFIX):
        return value[len(_NODE_REF_PREFIX):].strip()
    return value


def topological_sort_dag_nodes(
    raw_nodes: Sequence[Dict[str, Any]],
) -> Tuple[List[Dict[str, Any]], Dict[str, List[str]]]:
    """Validate unique node IDs, extract `@node:<id>` + `deps`, and topologically sort via Kahn's algorithm."""
    if not raw_nodes:
        raise FeatureDagError("Feature DAG must contain at least one node in 'nodes'")

    by_id: Dict[str, Dict[str, Any]] = {}
    order_index: Dict[str, int] = {}
    for idx, node in enumerate(raw_nodes):
        if not isinstance(node, dict):
            raise FeatureDagError(f"DAG node at index {idx} must be a JSON object")
        nid = str(node.get("id") or "").strip()
        if not nid or not re.fullmatch(r"[A-Za-z0-9_.-]+", nid):
            raise FeatureDagError(f"DAG node at index {idx} has missing or invalid 'id': {nid!r}")
        if nid in by_id:
            raise FeatureDagError(f"Duplicate DAG node id: '{nid}'")
        by_id[nid] = node
        order_index[nid] = idx

    deps_of: Dict[str, List[str]] = {}
    dependents_of: Dict[str, List[str]] = {nid: [] for nid in by_id}
    in_degree: Dict[str, int] = {}

    for nid, node in by_id.items():
        refs: Set[str] = set()
        _collect_node_refs(node, refs)
        explicit_deps = node.get("deps")
        if isinstance(explicit_deps, list):
            for d in explicit_deps:
                ds = str(d).strip()
                if ds.startswith(_NODE_REF_PREFIX):
                    ds = ds[len(_NODE_REF_PREFIX):].strip()
                if ds:
                    refs.add(ds)
        for dep in sorted(refs):
            if dep == nid:
                raise FeatureDagError(f"DAG node '{nid}' depends on itself")
            if dep not in by_id:
                raise FeatureDagError(f"DAG node '{nid}' references unknown upstream node '@node:{dep}'")
            dependents_of[dep].append(nid)
        sorted_deps = sorted(refs, key=lambda d: order_index[d])
        deps_of[nid] = sorted_deps
        in_degree[nid] = len(sorted_deps)

    ready = sorted([nid for nid, deg in in_degree.items() if deg == 0], key=lambda d: order_index[d])
    topo_ids: List[str] = []
    while ready:
        cur = ready.pop(0)
        topo_ids.append(cur)
        for nxt in dependents_of[cur]:
            in_degree[nxt] -= 1
            if in_degree[nxt] == 0:
                ready.append(nxt)
                ready.sort(key=lambda d: order_index[d])

    if len(topo_ids) != len(by_id):
        cycling = sorted(set(by_id.keys()) - set(topo_ids))
        raise FeatureDagError(f"Cycle detected in Feature DAG involving nodes: {cycling}")

    return [by_id[nid] for nid in topo_ids], deps_of


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _resolve_and_fingerprint_inputs(
    node_spec: Dict[str, Any],
    base_dir: Optional[Path],
    resolve_path_fn: Callable[[Union[str, Path], Optional[Path]], Path],
) -> Dict[str, str]:
    """Normalize the parameter-expanded node in place so the recipe reads the hashed files."""
    fingerprints: Dict[str, str] = {}

    def record(container: Dict[str, Any], key: str, label: str) -> None:
        raw = container.get(key)
        if not isinstance(raw, str) or not raw.strip() or raw.startswith(_NODE_REF_PREFIX):
            return
        path = Path(raw).expanduser()
        # Anchor even missing files here: the SDK otherwise falls back to cwd.
        if base_dir is not None and not path.is_absolute():
            path = base_dir / path
        resolved = resolve_path_fn(path, None)
        container[key] = str(resolved)
        fingerprints[label] = _sha256_file(resolved) if resolved.is_file() else f"missing:{resolved}"

    file_keys = (
        "path",
        "step_path",
        "in_step_path",
        "from_body_path",
        "target_path",
        "feature_path",
        "attach_to_path",
        "profile_path",
        "cutter_path",
        "cutter_step_path",
        "sheet_path",
        "spec_path",
        "loft_path",
        "patch_path",
    )
    cmd = str(node_spec.get("op") or node_spec.get("cmd") or "").strip().lower().replace("-", "_")
    if cmd == "load_step":
        record(node_spec, "in", "in")
    for k in file_keys:
        if cmd in ("save_step", "export_stl", "slice_svg", "export_viewer_mesh") and k in ("path", "step_path"):
            continue
        record(node_spec, k, k)

    for list_k in ("keepouts", "targets", "parts"):
        arr = node_spec.get(list_k)
        if isinstance(arr, list):
            for idx, elem in enumerate(arr):
                if isinstance(elem, dict):
                    for pk in ("path", "step_path"):
                        record(elem, pk, f"{list_k}[{idx}].{pk}")
    return fingerprints


def execute_feature_dag(
    dag_input: Union[Dict[str, Any], str, Path],
    *,
    run_recipe_fn: Callable[..., Dict[str, Any]],
    load_recipe_fn: Callable[[Union[Dict[str, Any], str, Path]], Tuple[Dict[str, Any], Optional[Path], Optional[Path]]],
    resolve_path_fn: Callable[[Union[str, Path], Optional[Path]], Path],
    cache_dir: Path,
    oracle_verifier: Any = None,
    param_overrides: Optional[Dict[str, Any]] = None,
    force_rebuild: bool = False,
    out_dir: Optional[Union[str, Path]] = None,
    project_id: Optional[str] = None,
    title: str = "",
    description: str = "",
    metadata: Optional[Dict[str, Any]] = None,
    runs_dir: Optional[Union[str, Path]] = None,
    registry: Any = None,
    mode: str = "auto",
    local_bin: Optional[Union[str, Path]] = None,
    remote_host: Optional[str] = None,
    remote_dir: Optional[str] = None,
    tolerance_mode: str = "strict",
    sync_tol_mm: Optional[float] = None,
    raise_on_error: bool = False,
) -> Dict[str, Any]:
    """Compile and incrementally execute a declarative Feature DAG using content-addressed node caching."""
    t_start = time.perf_counter()
    dag_doc, dag_file_path, dag_base_dir = load_recipe_fn(dag_input)

    raw_params = dag_doc.get("params") or {}
    if not isinstance(raw_params, dict):
        raise FeatureDagError("'params' in Feature DAG must be a JSON object")
    effective_params = copy.deepcopy(raw_params)
    if param_overrides:
        if not isinstance(param_overrides, dict):
            raise FeatureDagError("'param_overrides' must be a JSON object")
        effective_params.update(copy.deepcopy(param_overrides))

    raw_nodes = dag_doc.get("nodes")
    if not isinstance(raw_nodes, list):
        raise FeatureDagError("Feature DAG must contain a 'nodes' list")

    resolved_nodes: List[Dict[str, Any]] = resolve_dag_parameters(raw_nodes, effective_params)
    resolved_outputs: List[Dict[str, Any]] = resolve_dag_parameters(dag_doc.get("outputs") or [], effective_params)
    topo_nodes, deps_of = topological_sort_dag_nodes(resolved_nodes)
    node_by_id = {str(n["id"]).strip(): n for n in topo_nodes}

    cache_dir.mkdir(parents=True, exist_ok=True)
    eff_sync_tol = (1.0e-6 if tolerance_mode == "strict" else 1.0e-3) if sync_tol_mm is None else float(sync_tol_mm)

    node_cache_keys: Dict[str, str] = {}
    node_cached_meta: Dict[str, Dict[str, Any]] = {}
    node_cached_step_paths: Dict[str, Path] = {}
    dirty_nodes: Set[str] = set()

    for node in topo_nodes:
        nid = str(node["id"]).strip()
        deps = deps_of[nid]
        if any(d in dirty_nodes for d in deps):
            # Still compute deterministic Merkle key from upstream keys
            pass
        file_fps = _resolve_and_fingerprint_inputs(node, dag_base_dir, resolve_path_fn)
        spec_for_hash = {k: v for k, v in node.items() if k not in ("description", "comment")}
        key_payload = {
            "schema": DAG_CACHE_SCHEMA_VERSION,
            "tolerance_mode": tolerance_mode,
            "sync_tol_mm": round(eff_sync_tol, 12),
            "node": spec_for_hash,
            "files": file_fps,
            "parent_keys": {d: node_cache_keys[d] for d in deps},
        }
        canonical = json.dumps(key_payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        ckey = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]
        node_cache_keys[nid] = ckey

        entry_dir = cache_dir / ckey
        step_file = entry_dir / "node.step"
        meta_file = entry_dir / "meta.json"
        is_hit = False
        if not force_rebuild and not any(d in dirty_nodes for d in deps) and step_file.is_file() and meta_file.is_file():
            try:
                meta = json.loads(meta_file.read_text(encoding="utf-8"))
                if (
                    isinstance(meta, dict)
                    and meta.get("cache_key") == ckey
                    and meta.get("oracle_passed") is True
                    and meta.get("step_sha256") == _sha256_file(step_file)
                ):
                    is_hit = True
                    node_cached_meta[nid] = meta
                    node_cached_step_paths[nid] = step_file
            except Exception:
                is_hit = False

        if not is_hit:
            dirty_nodes.add(nid)

    # Determine which cached nodes must be loaded into memory (parents of dirty nodes OR requested outputs if we need STL/ProjectRegistry commit)
    output_specs: List[Dict[str, Any]] = []
    for idx, ospec in enumerate(resolved_outputs):
        if not isinstance(ospec, dict):
            continue
        cp = copy.deepcopy(ospec)
        raw_ref = str(cp.get("node") or cp.get("handle") or cp.get("in") or "").strip()
        if raw_ref.startswith(_NODE_REF_PREFIX):
            raw_ref = raw_ref[len(_NODE_REF_PREFIX):].strip()
        if not raw_ref or raw_ref not in node_by_id:
            raise FeatureDagError(f"DAG output #{idx} references unknown node '{raw_ref}'")
        cp["handle"] = raw_ref
        cp.pop("node", None)
        output_specs.append(cp)

    need_recipe_outputs = bool(output_specs) and (
        bool(dirty_nodes)
        or project_id is not None
        or any(bool(o.get("export_stl") or o.get("watertight_stl") or o.get("stl_path")) for o in output_specs)
    )

    # Fast zero-execution path: 100% cache hit, no STL generation or ProjectRegistry commit needed!
    if not dirty_nodes and not need_recipe_outputs:
        eff_out_dir = resolve_path_fn(out_dir, None) if out_dir is not None else (dag_base_dir or Path.cwd()).resolve()
        eff_out_dir.mkdir(parents=True, exist_ok=True)
        output_files: List[Dict[str, Any]] = []
        worst_sync = 0.0
        for nid, meta in node_cached_meta.items():
            worst_sync = max(worst_sync, float(meta.get("max_sync_err_mm", 0.0)))

        for ospec in output_specs:
            nid = ospec["handle"]
            pid = str(ospec.get("part_id") or nid).strip()
            raw_p = str(ospec.get("path") or ospec.get("out") or ospec.get("step_path") or f"{pid}.step")
            dst_p = Path(raw_p).expanduser()
            dst_p = dst_p.resolve() if dst_p.is_absolute() else (eff_out_dir / dst_p).resolve()
            dst_p.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(node_cached_step_paths[nid], dst_p)
            meta = node_cached_meta[nid]
            output_files.append(
                {
                    "kind": "step",
                    "path": str(dst_p),
                    "part_id": pid,
                    "handle": nid,
                    "bytes": dst_p.stat().st_size,
                    "oracle_passed": True,
                    "committed": True,
                    "max_sync_err_mm": float(meta.get("max_sync_err_mm", 0.0)),
                    "volume_mm3": float(meta.get("volume_mm3", 0.0)),
                    "faces": int(meta.get("faces", 0)),
                    "edges": int(meta.get("edges", 0)),
                    "vertices": int(meta.get("vertices", 0)),
                }
            )

        node_reports = [
            {
                "id": str(n["id"]).strip(),
                "cache_key": node_cache_keys[str(n["id"]).strip()],
                "cache_hit": True,
                "executed": False,
                "oracle_passed": True,
                "max_sync_err_mm": float(node_cached_meta[str(n["id"]).strip()].get("max_sync_err_mm", 0.0)),
                "volume_mm3": float(node_cached_meta[str(n["id"]).strip()].get("volume_mm3", 0.0)),
                "cached_step_path": str(node_cached_step_paths[str(n["id"]).strip()]),
            }
            for n in topo_nodes
        ]
        elapsed_ms = (time.perf_counter() - t_start) * 1000.0
        return {
            "ok": True,
            "dag_total_nodes": len(topo_nodes),
            "dag_cache_hits": len(topo_nodes),
            "dag_executed_nodes": 0,
            "params": effective_params,
            "node_reports": node_reports,
            "output_files": output_files,
            "oracle_summary": {
                "all_passed": True,
                "audited_operations": len(topo_nodes),
                "passed_operations": len(topo_nodes),
                "failed_operations": 0,
                "output_part_count": len(output_files),
                "all_output_parts_passed": True,
                "worst_sync_err_mm": worst_sync,
                "within_tolerance": worst_sync <= eff_sync_tol,
            },
            "max_sync_err_mm": worst_sync,
            "total_elapsed_ms": elapsed_ms,
        }

    # Build minimal incremental recipe: load required cached boundary parents + execute dirty nodes + save dirty nodes to cache
    needed_cached_loads: Set[str] = set()
    for nid in dirty_nodes:
        for dep in deps_of[nid]:
            if dep not in dirty_nodes:
                needed_cached_loads.add(dep)
    if need_recipe_outputs:
        for ospec in output_specs:
            if ospec["handle"] not in dirty_nodes:
                needed_cached_loads.add(ospec["handle"])

    compiled_steps: List[Dict[str, Any]] = []
    dirty_stage_targets: Dict[str, Path] = {}
    node_for_step: Dict[int, str] = {}

    for node in topo_nodes:
        nid = str(node["id"]).strip()
        if nid not in dirty_nodes:
            if nid in needed_cached_loads:
                compiled_steps.append(
                    {
                        "cmd": "load_step",
                        "path": str(node_cached_step_paths[nid]),
                        "out": nid,
                        "heal_ssi": False,
                    }
                )
            continue

        step_obj = _rewrite_node_refs_to_handles(copy.deepcopy(node))
        raw_op = str(step_obj.get("op") or step_obj.get("cmd") or "").strip()
        if not raw_op:
            raise FeatureDagError(f"DAG node '{nid}' is missing 'op' (or 'cmd')")
        op_low = raw_op.lower()
        if op_low.replace("-", "_") in {"tube", "step_tube", "sweep_tube"}:
            step_obj["cmd"] = "tube"
            if step_obj.get("spec_path"):
                step_obj["spec_path"] = str(resolve_path_fn(step_obj["spec_path"], dag_base_dir))
        elif op_low in {"union", "difference", "intersect", "intersection", "diff", "sub"} and not step_obj.get("cmd"):
            step_obj["cmd"] = "boolean"
            step_obj["op"] = op_low
        elif "cmd" not in step_obj:
            step_obj["cmd"] = raw_op

        step_obj.pop("id", None)
        step_obj.pop("deps", None)
        step_obj["out"] = nid
        node_for_step[len(compiled_steps)] = nid
        compiled_steps.append(step_obj)

        # Persist newly computed dirty node into content-addressed cache if it produces a B-Rep handle
        non_handle_cmds = {"diagnose", "diagnose_brep", "select", "select_entities", "inspect", "inspect_brep", "mass_props", "ray_probe", "slice_svg"}
        if str(step_obj["cmd"]).strip().lower().replace("-", "_") not in non_handle_cmds:
            ckey = node_cache_keys[nid]
            entry_dir = cache_dir / ckey
            entry_dir.mkdir(parents=True, exist_ok=True)
            stage_step = entry_dir / f".staging_{nid}.step"
            dirty_stage_targets[nid] = stage_step
            compiled_steps.append(
                {
                    "cmd": "save_step",
                    "handle": nid,
                    "path": str(stage_step),
                    "part_id": f"__dag_cache_{nid}",
                }
            )

    compiled_recipe: Dict[str, Any] = {
        "name": str(title or dag_doc.get("name") or dag_doc.get("title") or "feature_dag"),
        "stop_on_error": True,
        "steps": compiled_steps,
    }
    if output_specs:
        compiled_recipe["outputs"] = output_specs

    # Note: execute recipe first without ProjectRegistry commit so internal `__dag_cache_*` save_step entries
    # are separated cleanly from user `outputs` before committing to ProjectRegistry!
    eff_out_dir = resolve_path_fn(out_dir, None) if out_dir is not None else (dag_base_dir or Path.cwd()).resolve()
    eff_out_dir.mkdir(parents=True, exist_ok=True)

    report = run_recipe_fn(
        compiled_recipe,
        out_dir=eff_out_dir,
        project_id=None,
        runs_dir=runs_dir,
        mode=mode,
        local_bin=local_bin,
        remote_host=remote_host,
        remote_dir=remote_dir,
        tolerance_mode=tolerance_mode,
        sync_tol_mm=sync_tol_mm,
        raise_on_error=False,
    )

    # Inspection operations may return their input handle. Only the compiled
    # operation index identifies the node and excludes internal cache I/O.
    node_results: Dict[str, Dict[str, Any]] = {}
    for position, result in enumerate(report.get("steps", [])):
        if isinstance(result, dict):
            nid = node_for_step.get(result.get("step_index", position))
            if nid is not None:
                node_results[nid] = result

    for nid, stage_step in dirty_stage_targets.items():
        ckey = node_cache_keys[nid]
        entry_dir = cache_dir / ckey
        final_step = entry_dir / "node.step"
        meta_file = entry_dir / "meta.json"
        sres = node_results.get(nid, {})
        if report.get("ok") and stage_step.is_file() and sres.get("ok", False) and sres.get("oracle_passed", False):
            stage_step.replace(final_step)
            meta_obj = {
                "schema": DAG_CACHE_SCHEMA_VERSION,
                "node_id": nid,
                "cache_key": ckey,
                "oracle_passed": True,
                "max_sync_err_mm": float(sres.get("max_sync_err_mm", 0.0)),
                "volume_mm3": float(sres.get("volume_mm3", 0.0)),
                "faces": int(sres.get("faces", 0)),
                "edges": int(sres.get("edges", 0)),
                "vertices": int(sres.get("vertices", 0)),
                "step_sha256": _sha256_file(final_step),
            }
            meta_file.write_text(json.dumps(meta_obj, indent=2) + "\n", encoding="utf-8")
            node_cached_meta[nid] = meta_obj
            node_cached_step_paths[nid] = final_step
        else:
            stage_step.unlink(missing_ok=True)

    # Filter internal `__dag_cache_*` files out of user-facing `output_files`
    user_output_files = [
        f
        for f in report.get("output_files", [])
        if isinstance(f, dict) and not str(f.get("part_id", "")).startswith("__dag_cache_")
    ]
    report["output_files"] = user_output_files

    # Optional ProjectRegistry commit for user outputs
    if project_id is not None and report.get("ok", False) and user_output_files:
        from cegitsu.project_registry import ProjectRegistry

        reg = registry or ProjectRegistry(
            runs_dir=Path(runs_dir).resolve() if runs_dir else (cache_dir.parent).resolve(),
            oracle_verifier=oracle_verifier,
        )
        parts_spec: List[Dict[str, Any]] = []
        stl_by_pid = {
            str(f.get("part_id")): Path(str(f["path"]))
            for f in user_output_files
            if f.get("kind") == "stl" and Path(str(f.get("path", ""))).is_file()
        }
        for f in user_output_files:
            if f.get("kind") != "step":
                continue
            pid = str(f.get("part_id") or Path(str(f["path"])).stem)
            entry: Dict[str, Any] = {
                "part_id": pid,
                "step_path": str(f["path"]),
                "label": str(f.get("label") or pid),
                "oracle_report": {
                    "oracle_passed": bool(f.get("oracle_passed", False)),
                    "committed": bool(f.get("committed", False)),
                    "max_sync_err_mm": float(f.get("max_sync_err_mm", 0.0)),
                },
            }
            if pid in stl_by_pid:
                entry["stl_path"] = str(stl_by_pid[pid])
            parts_spec.append(entry)
        if parts_spec:
            detail = reg.commit_version(
                str(project_id).strip(),
                parts_spec,
                recipe=dag_doc,
                description=str(title or description or dag_doc.get("title") or "").strip(),
                metadata=dict(metadata or {}),
            )
            report["registry_committed"] = True
            report["project_id"] = detail["project_id"]
            report["version"] = detail["version"]
            report["version_dir"] = detail["version_dir"]
            report["part_step_paths"] = detail["paths"]["part_step_paths"]

    node_reports = []
    worst_sync = 0.0
    for n in topo_nodes:
        nid = str(n["id"]).strip()
        was_hit = nid not in dirty_nodes
        sres = node_cached_meta.get(nid) if was_hit else node_results.get(nid, {})
        msync = float((sres or {}).get("max_sync_err_mm", 0.0))
        worst_sync = max(worst_sync, msync)
        nr: Dict[str, Any] = {
            "id": nid,
            "cache_key": node_cache_keys[nid],
            "cache_hit": was_hit,
            "executed": nid in node_results,
            "ok": True if was_hit else bool((sres or {}).get("ok", False)),
            "oracle_passed": True if was_hit else bool((sres or {}).get("oracle_passed", False)),
            "max_sync_err_mm": msync,
            "volume_mm3": float((sres or {}).get("volume_mm3", 0.0)),
        }
        if nid in node_cached_step_paths:
            nr["cached_step_path"] = str(node_cached_step_paths[nid])
        for extra_k in ("achieved_r_mm", "shift_mm", "achieved_min_clearance_mm", "feature_tag"):
            if isinstance(sres, dict) and extra_k in sres:
                nr[extra_k] = sres[extra_k]
        node_reports.append(nr)

    report["dag_total_nodes"] = len(topo_nodes)
    report["dag_cache_hits"] = len(topo_nodes) - len(dirty_nodes)
    report["dag_executed_nodes"] = len(node_results)
    report["params"] = effective_params
    report["node_reports"] = node_reports
    report["max_sync_err_mm"] = max(worst_sync, float(report.get("oracle_summary", {}).get("worst_sync_err_mm") or 0.0))
    report["total_elapsed_ms"] = (time.perf_counter() - t_start) * 1000.0
    if dag_file_path is not None:
        report["dag_path"] = str(dag_file_path)

    if raise_on_error and not report.get("ok", False):
        raise RuntimeError(str(report.get("error") or "Feature DAG execution failed"))
    return report
