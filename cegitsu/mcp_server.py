#!/usr/bin/env python3
"""Cegitsu MCP server (JSON-RPC 2.0 over stdio and optional HTTP `/mcp`, Python 3.9+ stdlib only)."""

from __future__ import annotations

import argparse
import contextlib
from contextvars import ContextVar
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from cegitsu.binary_manager import CEGITSU_VERSION, ensure_cegitsu_binary, find_existing_binary
from cegitsu.client import (
    get_runs_dir as _client_get_runs_dir,
    run_feature_dag as sdk_run_feature_dag,
    run_recipe as sdk_run_recipe,
)
from cegitsu.project_registry import ProjectRegistry

MCP_SERVER_NAME = os.environ.get("CEGITSU_MCP_SERVER_NAME", "cegitsu-mcp").strip() or "cegitsu-mcp"
MCP_SERVER_VERSION = CEGITSU_VERSION


def resolve_active_local_bin() -> Path:
    return ensure_cegitsu_binary(auto_download=True)


MIN_SYNC_TOL_MM = 1.0e-6               # 1e-6: 推奨しない最小 (minimum floor)
STRICT_SYNC_TOL_MM = 1.0e-6
DEFAULT_SYNC_TOL_MM = 1.0e-5           # 1e-5: 普段使い用最小 (DEFAULT)
RECOMMENDED_MAX_SYNC_TOL_MM = 1.0e-4   # 1e-4: 普段使い用最大
DEFAULT_TOLERANT_SYNC_TOL_MM = 1.0e-3  # 1e-3: 推奨しないが、最速
MAX_TOLERANT_SYNC_CAP_MM = 1.0e-2      # 1e-2: 推奨しない最大 (hard ceiling)
NON_GEOMETRY_TOOLS = frozenset({"list_viewer_comments", "list_projects", "get_version_detail"})


def _classify_tolerance_tier(tol_mm: float) -> Tuple[str, bool]:
    """Classify sync_tol_mm into the 5-tier Cegitsu guideline and (tier_name, recommended_band)."""
    if tol_mm < DEFAULT_SYNC_TOL_MM * (1.0 - 1e-12):
        return "min_not_recommended", False
    if tol_mm <= RECOMMENDED_MAX_SYNC_TOL_MM * (1.0 + 1e-12):
        return "recommended", True
    if tol_mm <= DEFAULT_TOLERANT_SYNC_TOL_MM * (1.0 + 1e-12):
        return "fast_not_recommended", False
    return "max_not_recommended", False


def _resolve_tolerance_params(args: Dict[str, Any]) -> Tuple[str, float]:
    """Validate and resolve (tolerance_mode, requested_sync_tol_mm).

    5-tier sync_tol_mm contract (allowed [1e-6, 1e-2] mm):
      - 1e-6 mm: min_not_recommended (legacy 'strict' floor)
      - 1e-5 mm: recommended everyday min (DEFAULT, 'standard')
      - 1e-4 mm: recommended everyday max ('standard')
      - 1e-3 mm: fast_not_recommended (default when tolerance_mode='tolerant')
      - 1e-2 mm: max_not_recommended (hard cap)
    """
    raw_mode = args.get("tolerance_mode")
    explicit_mode = False
    if raw_mode is None or (isinstance(raw_mode, str) and not raw_mode.strip()):
        mode = "standard"
    elif isinstance(raw_mode, str):
        mode = raw_mode.strip().lower()
        explicit_mode = True
    else:
        raise ValueError(
            f"Invalid tolerance_mode: {raw_mode!r}. Must be 'strict', 'standard', or 'tolerant'."
        )

    if mode not in ("strict", "standard", "tolerant"):
        raise ValueError(
            f"Invalid tolerance_mode: {raw_mode!r}. Must be 'strict', 'standard', or 'tolerant'."
        )

    raw_tol = args.get("sync_tol_mm")
    if raw_tol is None:
        if mode == "strict":
            tol = STRICT_SYNC_TOL_MM
        elif mode == "tolerant":
            tol = DEFAULT_TOLERANT_SYNC_TOL_MM
        else:
            tol = DEFAULT_SYNC_TOL_MM
    else:
        if isinstance(raw_tol, bool):
            raise ValueError("sync_tol_mm must be a finite positive number, not bool.")
        try:
            tol = float(raw_tol)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"Invalid sync_tol_mm: {raw_tol!r}.") from exc
        if not math.isfinite(tol) or tol < MIN_SYNC_TOL_MM:
            raise ValueError(
                f"sync_tol_mm must be >= {MIN_SYNC_TOL_MM} mm (minimum floor; got {raw_tol!r})."
            )
        if not explicit_mode:
            if tol <= STRICT_SYNC_TOL_MM * (1.0 + 1e-12):
                mode = "strict"
            elif tol <= RECOMMENDED_MAX_SYNC_TOL_MM * (1.0 + 1e-12):
                mode = "standard"
            else:
                mode = "tolerant"

    cap = STRICT_SYNC_TOL_MM if mode == "strict" else MAX_TOLERANT_SYNC_CAP_MM
    if tol > cap * (1.0 + 1e-12):
        raise ValueError(
            f"sync_tol_mm={tol} exceeds maximum allowed cap {cap} mm for tolerance_mode='{mode}'."
        )
    return mode, tol


def _extract_max_sync_err_mm(res: Dict[str, Any]) -> Optional[float]:
    """Extract the worst measured geometric sync error (mm) from a tool output dict."""
    candidates: List[float] = []

    def _add(val: Any) -> None:
        if isinstance(val, bool) or val is None:
            return
        if isinstance(val, (int, float)):
            fv = float(val)
            if math.isfinite(fv):
                candidates.append(fv)

    for key in ("max_sync_err_mm", "max_vertex_plane_err", "max_sync_pos_mm", "max_sync_neg_mm"):
        if key in res:
            _add(res.get(key))

    for sub_key in ("stats", "oracle", "oracle_summary", "diag"):
        sub = res.get(sub_key)
        if isinstance(sub, dict):
            for k in ("max_sync_err_mm", "max_vertex_plane_err", "worst_sync_err_mm"):
                _add(sub.get(k))

    for list_key in ("steps", "parts", "output_files"):
        items = res.get(list_key)
        if isinstance(items, list):
            for item in items:
                if isinstance(item, dict):
                    _add(item.get("max_sync_err_mm"))

    if not candidates:
        return None
    return max(candidates)


def _evaluate_strict_passed(
    tool_name: str,
    res: Dict[str, Any],
    max_sync_err_mm: Optional[float],
) -> bool:
    """Re-evaluate tool result strictly against 1e-6 mm ExactOracle contract."""
    if not isinstance(res, dict):
        return False
    if res.get("error"):
        return False
    for flag in ("oracle_passed", "watertight_certified", "ok", "committed"):
        if flag in res and res[flag] is False:
            return False
    for fail_key in ("failures", "oracle_failures"):
        failures = res.get(fail_key)
        if isinstance(failures, list) and len(failures) > 0:
            return False

    if tool_name in ("run_recipe", "run_feature_dag"):
        osum = res.get("oracle_summary")
        if isinstance(osum, dict):
            if osum.get("all_passed") is False or int(osum.get("failed_operations", 0)) > 0:
                return False
    elif tool_name == "audit_assembly":
        if res.get("all_parts_oracle_passed") is not True:
            return False
        parts = res.get("parts")
        if not isinstance(parts, list) or len(parts) == 0:
            return False
        for part in parts:
            if not isinstance(part, dict) or part.get("oracle_passed") is not True:
                return False

    if max_sync_err_mm is None:
        if tool_name not in NON_GEOMETRY_TOOLS:
            return False
    else:
        if not math.isfinite(max_sync_err_mm) or max_sync_err_mm > STRICT_SYNC_TOL_MM:
            return False
    return True


def _stamp_tolerance_fields(
    tool_name: str,
    res: Dict[str, Any],
    tol_mode: str,
    req_tol_mm: float,
) -> Dict[str, Any]:
    """Always stamp 5-tier tolerance telemetry fields onto every MCP tool JSON output."""
    out = dict(res) if isinstance(res, dict) else {"result": res}
    measured = _extract_max_sync_err_mm(out)
    strict_ok = _evaluate_strict_passed(tool_name, out, measured)
    tier, rec_band = _classify_tolerance_tier(req_tol_mm)
    out["tolerance_mode"] = tol_mode
    out["requested_sync_tol_mm"] = req_tol_mm
    out["tolerance_tier"] = tier
    out["recommended_band"] = rec_band
    out["max_sync_err_mm"] = measured
    out["strict_passed"] = strict_ok
    return out


def get_runs_dir() -> Path:
    override = (
        os.environ.get("CEGITSU_RUNS_DIR", "").strip()
        or os.environ.get("CEGIS_RUNS_DIR", "").strip()
    )
    if override:
        return Path(override).expanduser().resolve()
    return _client_get_runs_dir().resolve()


def resolve_local_path(p: str) -> Path:
    path = Path(p)
    if not path.is_absolute():
        path = Path.cwd() / path
    return path.resolve()


def _extract_last_json(text: str) -> Optional[Dict[str, Any]]:
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    for ln in reversed(lines):
        if ln.startswith("{") and ln.endswith("}"):
            try:
                return json.loads(ln)
            except json.JSONDecodeError:
                continue
    return None


class CegitsuRunner:
    """Dispatches Cegitsu native kernel CLI commands locally."""

    def __init__(self) -> None:
        self._active_tol_flags: ContextVar[Tuple[str, ...]] = ContextVar("tolerance_flags", default=())

    @contextlib.contextmanager
    def tolerance_scope(self, tolerance_mode: str, sync_tol_mm: float):
        flags = (
            "--tolerance-mode",
            tolerance_mode,
            "--sync-tol-mm",
            f"{sync_tol_mm:.17g}",
        )
        token = self._active_tol_flags.set(flags)
        try:
            yield
        finally:
            self._active_tol_flags.reset(token)

    def _substitute_placeholders(
        self,
        args: List[str],
        in_map: Dict[str, str],
        out_map: Dict[str, str],
    ) -> List[str]:
        resolved: List[str] = []
        for tok in args:
            if tok.startswith("@IN:"):
                resolved.append(in_map[tok[4:]])
            elif tok.startswith("@OUT:"):
                resolved.append(out_map[tok[5:]])
            elif "=@IN:" in tok:
                pre, k = tok.split("=@IN:", 1)
                resolved.append(f"{pre}={in_map[k]}")
            elif "=@OUT:" in tok:
                pre, k = tok.split("=@OUT:", 1)
                resolved.append(f"{pre}={out_map[k]}")
            else:
                resolved.append(tok)
        return resolved

    def run_cli(
        self,
        subcmd: str,
        args: List[str],
        in_files: Dict[str, Path],
        out_files: Dict[str, Path],
    ) -> Tuple[int, Optional[Dict[str, Any]], str]:
        effective_args = [*self._active_tol_flags.get(), *args]
        local_bin = resolve_active_local_bin()
        for key, local_path in in_files.items():
            if not local_path.is_file():
                raise FileNotFoundError(f"Input STEP file not found ({key}): {local_path}")
        for p in out_files.values():
            p.parent.mkdir(parents=True, exist_ok=True)
        in_map = {k: str(v) for k, v in in_files.items()}
        out_map = {k: str(v) for k, v in out_files.items()}
        cmd = [str(local_bin), subcmd, *self._substitute_placeholders(effective_args, in_map, out_map)]
        proc = subprocess.run(cmd, capture_output=True, text=True)
        parsed = _extract_last_json(proc.stdout)
        return proc.returncode, parsed, (proc.stderr or proc.stdout).strip()


CegisRunner = CegitsuRunner
RUNNER = CegitsuRunner()


def _format_vec3(v: Any, name: str) -> str:
    if not isinstance(v, list) or len(v) != 3:
        raise ValueError(f"'{name}' must be a 3-element numeric list [x, y, z].")
    return f"{float(v[0])},{float(v[1])},{float(v[2])}"


def _probe_number(value: Any, name: str) -> float:
    if type(value) not in (int, float) or not -sys.float_info.max <= value <= sys.float_info.max:
        raise ValueError(f"{name} requires finite numbers")
    return float(value)


def _probe_list(value: Any, name: str) -> List[Any]:
    if not isinstance(value, list) or not value:
        raise ValueError(f"{name} requires a non-empty array")
    return value


def _probe_bool(args: Dict[str, Any], name: str, default: bool) -> bool:
    value = args.get(name, default)
    if not isinstance(value, bool):
        raise ValueError(f"{name} must be boolean")
    return value


def tool_inspect_brep(args: Dict[str, Any]) -> Dict[str, Any]:
    args = {k: v for k, v in args.items() if v is not None}
    if not args.get("step_path"):
        raise ValueError("step_path is required")
    in_path = resolve_local_path(args["step_path"])
    cli_args = ["--in", "@IN:in"]
    if not _probe_bool(args, "heal_ssi", True):
        cli_args.append("--no-heal-ssi")
    if not _probe_bool(args, "include_edges", False):
        cli_args.append("--no-edges")
    if "bbox" in args:
        box = [_probe_number(x, "bbox") for x in _probe_list(args["bbox"], "bbox")]
        if len(box) != 6 or any(lo > hi for lo, hi in zip(box[:3], box[3:])):
            raise ValueError("bbox requires [xmin,ymin,zmin,xmax,ymax,zmax] in ascending axis order")
        cli_args.extend(["--bbox", ",".join(map(str, box))])
    if "surface_kinds" in args:
        kinds = args["surface_kinds"]
        kinds = [kinds] if isinstance(kinds, str) else _probe_list(kinds, "surface_kinds")
        if any(not isinstance(k, str) or not k.strip() or "," in k or k.startswith("--") for k in kinds):
            raise ValueError("surface_kinds requires non-empty surface names")
        cli_args.extend(["--surface-kinds", ",".join(kinds)])
    for key, flag in (("min_area_mm2", "--min-area"), ("max_area_mm2", "--max-area")):
        if key in args:
            area = _probe_number(args[key], key)
            if area < 0:
                raise ValueError(f"{key} must be non-negative")
            cli_args.extend([flag, str(area)])
    if args.get("min_area_mm2", 0) > args.get("max_area_mm2", math.inf):
        raise ValueError("min_area_mm2 exceeds max_area_mm2")
    if "face_ids" in args:
        ids = _probe_list(args["face_ids"], "face_ids")
        if any(type(i) is not int or not 0 <= i <= 2147483647 for i in ids):
            raise ValueError("face_ids requires non-negative 32-bit integers")
        cli_args.extend(["--face-ids", ",".join(map(str, ids))])
    if "max_faces" in args:
        limit = args["max_faces"]
        if type(limit) is not int or not 1 <= limit <= 2147483647:
            raise ValueError("max_faces requires a positive 32-bit integer")
        cli_args.extend(["--max-faces", str(limit)])
    rc, parsed, detail = RUNNER.run_cli("inspect-step", cli_args, {"in": in_path}, {})
    if parsed is None:
        raise RuntimeError(f"inspect-step failed (rc={rc}): {detail}")
    return parsed


def tool_ray_probe(args: Dict[str, Any]) -> Dict[str, Any]:
    in_path = resolve_local_path(args["step_path"])
    origin = _format_vec3(args["origin"], "origin")
    direction = _format_vec3(args["direction"], "direction")
    cli_args = ["--in", "@IN:in", "--origin", origin, "--dir", direction]
    if args.get("both_ways", False):
        cli_args.append("--both-ways")
    if not args.get("heal_ssi", True):
        cli_args.append("--no-heal-ssi")
    rc, parsed, detail = RUNNER.run_cli("ray-probe", cli_args, {"in": in_path}, {})
    if parsed is None:
        raise RuntimeError(f"ray-probe failed (rc={rc}): {detail}")
    return parsed


def tool_slice_svg(args: Dict[str, Any]) -> Dict[str, Any]:
    args = {k: v for k, v in args.items() if v is not None}
    if not args.get("step_path"):
        raise ValueError("step_path is required")
    in_path = resolve_local_path(args["step_path"])
    axis = str(args.get("axis", "X")).strip().upper()
    if axis not in ("X", "Y", "Z"):
        raise ValueError("axis must be X, Y or Z")
    if ("coord_mm" in args) == ("coords_mm" in args):
        raise ValueError("Specify exactly one of coord_mm or coords_mm")
    multi = "coords_mm" in args
    coords = _probe_list(args["coords_mm"], "coords_mm") if multi else [args["coord_mm"]]
    values = [_probe_number(x, "coords_mm" if multi else "coord_mm") for x in coords]
    cli_args = ["--in", "@IN:in", "--axis", axis, "--coords" if multi else "--coord", ",".join(map(str, values))]
    outputs: Dict[str, Path] = {}
    if "svg_out_path" in args:
        path = args["svg_out_path"]
        if len(values) != 1 or not isinstance(path, str) or not path.strip():
            raise ValueError("svg_out_path requires a non-empty path and a single plane")
        outputs["svg"] = resolve_local_path(path)
        cli_args.extend(["--out", "@OUT:svg"])
    if not _probe_bool(args, "heal_ssi", True):
        cli_args.append("--no-heal-ssi")
    rc, parsed, detail = RUNNER.run_cli("slice-svg", cli_args, {"in": in_path}, outputs)
    if parsed is None:
        raise RuntimeError(f"slice-svg failed (rc={rc}): {detail}")
    if outputs:
        target = parsed["sections"][0] if multi else parsed
        target["svg_path"] = str(outputs["svg"])
    return parsed


def tool_check_danger_band(args: Dict[str, Any]) -> Dict[str, Any]:
    a_path = resolve_local_path(args["a_step_path"])
    b_path = resolve_local_path(args["b_step_path"])
    min_gap = float(args.get("min_gap_mm", 1e-6))
    max_gap = float(args.get("max_gap_mm", 0.15))
    cli_args = ["--a", "@IN:a", "--b", "@IN:b", "--min-gap", str(min_gap), "--max-gap", str(max_gap)]
    out_files: Dict[str, Path] = {}
    if args.get("snap_out_path"):
        snap_path = resolve_local_path(args["snap_out_path"])
        out_files["snap"] = snap_path
        cli_args.extend(["--snap-out", "@OUT:snap"])
    if not args.get("heal_ssi", True):
        cli_args.append("--no-heal-ssi")
    rc, parsed, detail = RUNNER.run_cli("danger-band", cli_args, {"a": a_path, "b": b_path}, out_files)
    if parsed is None:
        raise RuntimeError(f"danger-band failed (rc={rc}): {detail}")
    if "snap" in out_files:
        parsed["snap_out_path"] = str(out_files["snap"])
    return parsed


def tool_step_roundtrip(args: Dict[str, Any]) -> Dict[str, Any]:
    in_path = resolve_local_path(args["in_step_path"])
    out_path = resolve_local_path(args["out_step_path"])
    cli_args = ["--in", "@IN:in", "--out", "@OUT:out"]
    if args.get("heal_ssi", True):
        cli_args.append("--heal-ssi")
    rc, parsed, detail = RUNNER.run_cli("step-roundtrip", cli_args, {"in": in_path}, {"out": out_path})
    if parsed is None:
        raise RuntimeError(f"step-roundtrip failed (rc={rc}): {detail}")
    parsed["out_step_path"] = str(out_path)
    return parsed


def tool_step_boolean(args: Dict[str, Any]) -> Dict[str, Any]:
    a_path = resolve_local_path(args["a_step_path"])
    b_path = resolve_local_path(args["b_step_path"])
    out_path = resolve_local_path(args["out_step_path"])
    op = str(args.get("op", "difference"))
    auto_snap = bool(args.get("auto_snap_flush", False))
    allow_danger = bool(args.get("allow_danger_band", False))
    min_gap = float(args.get("min_gap_mm", 1e-6))
    max_gap = float(args.get("max_gap_mm", 0.15))
    heal_ssi = bool(args.get("heal_ssi", True))
    use_gpu = bool(args.get("use_gpu", True))

    danger_report: Optional[Dict[str, Any]] = None
    b_for_bool = b_path
    snapped_tmp_dir: Optional[tempfile.TemporaryDirectory] = None

    try:
        if not allow_danger:
            db_args = ["--a", "@IN:a", "--b", "@IN:b", "--min-gap", str(min_gap), "--max-gap", str(max_gap)]
            db_out: Dict[str, Path] = {}
            if auto_snap:
                snapped_tmp_dir = tempfile.TemporaryDirectory(prefix="cegis_snap_b_")
                snap_local = Path(snapped_tmp_dir.name) / "snapped_b.step"
                db_out["snap"] = snap_local
                db_args.extend(["--snap-out", "@OUT:snap"])
            if not heal_ssi:
                db_args.append("--no-heal-ssi")

            rc_db, db_parsed, db_detail = RUNNER.run_cli("danger-band", db_args, {"a": a_path, "b": b_path}, db_out)
            if db_parsed is None:
                raise RuntimeError(f"danger-band pre-gate failed (rc={rc_db}): {db_detail}")
            danger_report = db_parsed

            if db_parsed.get("has_danger_band") and not auto_snap:
                return {
                    "status": "DANGER_BAND_BLOCKED",
                    "blocked_before_commit": True,
                    "committed": False,
                    "oracle_passed": False,
                    "recommended_action": "snap_flush",
                    "composite_snap_vector_mm": db_parsed.get("composite_snap_vector_mm", [0.0, 0.0, 0.0]),
                    "danger_band": db_parsed,
                    "message": (
                        "Detected sliver gap / step misalignment in Danger-Band (1e-6 < gap <= 0.15 mm). "
                        "Re-run with auto_snap_flush=true or use boolean_feature_constrained(on_face/flush_with)."
                    ),
                }
            if db_parsed.get("has_danger_band") and auto_snap:
                b_for_bool = db_out["snap"]

        b_cli = ["--a", "@IN:a", "--b", "@IN:b", "--op", op, "--out", "@OUT:out"]
        if not heal_ssi:
            b_cli.append("--no-heal-ssi")
        if not use_gpu:
            b_cli.append("--no-gpu")

        rc, parsed, detail = RUNNER.run_cli(
            "step-boolean",
            b_cli,
            {"a": a_path, "b": b_for_bool},
            {"out": out_path},
        )
        if parsed is None:
            raise RuntimeError(f"step-boolean failed (rc={rc}): {detail}")
        parsed["status"] = "COMMITTED" if parsed.get("committed") else "REJECTED"
        parsed["auto_snapped"] = bool(danger_report and danger_report.get("has_danger_band") and auto_snap)
        parsed["out_step_path"] = str(out_path)
        if danger_report is not None:
            parsed["danger_band"] = danger_report
        return parsed
    finally:
        if snapped_tmp_dir is not None:
            snapped_tmp_dir.cleanup()


def tool_boolean_feature_constrained(args: Dict[str, Any]) -> Dict[str, Any]:
    in_path = resolve_local_path(args["in_step_path"])
    out_path = resolve_local_path(args["out_step_path"])
    cli_args = [
        "--in", "@IN:in",
        "--out", "@OUT:out",
        "--op", str(args.get("op", "difference")),
        "--shape", str(args.get("shape", "cylinder")),
        "--on-face", str(args.get("on_face", "top")),
    ]
    if args.get("up_to_face"):
        cli_args.extend(["--up-to-face", str(args["up_to_face"])])
    if args.get("through_all", False):
        cli_args.append("--through-all")
    if "depth_mm" in args:
        cli_args.extend(["--depth", str(float(args["depth_mm"]))])
    if "embed_mm" in args:
        cli_args.extend(["--embed", str(float(args["embed_mm"]))])
    flush_with = args.get("flush_with")
    if flush_with:
        if isinstance(flush_with, list):
            fw_str = ",".join(str(x) for x in flush_with)
        else:
            fw_str = str(flush_with)
        if fw_str:
            cli_args.extend(["--flush-with", fw_str])
    if "width_mm" in args:
        cli_args.extend(["--width", str(float(args["width_mm"]))])
    if "length_mm" in args:
        cli_args.extend(["--length", str(float(args["length_mm"]))])
    if "radius_mm" in args:
        cli_args.extend(["--radius", str(float(args["radius_mm"]))])
    if "offset_u_mm" in args:
        cli_args.extend(["--offset-u", str(float(args["offset_u_mm"]))])
    if "offset_v_mm" in args:
        cli_args.extend(["--offset-v", str(float(args["offset_v_mm"]))])
    if not args.get("heal_ssi", True):
        cli_args.append("--no-heal-ssi")
    if not args.get("use_gpu", True):
        cli_args.append("--no-gpu")

    rc, parsed, detail = RUNNER.run_cli("constrained-boolean", cli_args, {"in": in_path}, {"out": out_path})
    if parsed is None:
        raise RuntimeError(f"constrained-boolean failed (rc={rc}): {detail}")
    parsed["out_step_path"] = str(out_path)
    return parsed


def tool_step_fillet(args: Dict[str, Any]) -> Dict[str, Any]:
    in_path = resolve_local_path(args["in_step_path"])
    out_path = resolve_local_path(args["out_step_path"])
    if args.get("select") is not None or args.get("feature_tag") or isinstance(args.get("edges"), dict):
        step_op: Dict[str, Any] = {
            "cmd": "fillet",
            "in": "h_in",
            "out": "h_out",
            "radius_mm": float(args.get("radius_mm", 0.5)),
            "select": args["select"] if args.get("select") is not None else args.get("edges", "auto-outer-rim"),
            "feature_tag": str(args.get("feature_tag") or ""),
        }
        return _execute_single_worker_op(args, in_path, out_path, step_op)
    radius = float(args.get("radius_mm", 0.5))
    edges = str(args.get("edges", "auto-outer-rim"))
    cli_args = ["--in", "@IN:in", "--out", "@OUT:out", "--radius", str(radius), "--edges", edges]
    rc, parsed, detail = RUNNER.run_cli("step-fillet", cli_args, {"in": in_path}, {"out": out_path})
    if parsed is None:
        raise RuntimeError(f"step-fillet failed (rc={rc}): {detail}")
    parsed["out_step_path"] = str(out_path)
    return parsed


def tool_step_shell(args: Dict[str, Any]) -> Dict[str, Any]:
    in_path = resolve_local_path(args["in_step_path"])
    out_path = resolve_local_path(args["out_step_path"])
    thickness = float(args["thickness_mm"])
    if (
        args.get("select") is not None
        or isinstance(args.get("open_faces"), (dict, list))
        or args.get("rim_tag")
        or args.get("outer_tag")
        or args.get("inner_tag")
    ):
        step_op = {
            "cmd": "shell",
            "in": "h_in",
            "out": "h_out",
            "thickness_mm": thickness,
            "open_faces": args["select"] if args.get("select") is not None else args.get("open_faces", "bottom"),
            "outer_tag": str(args.get("outer_tag") or "outer_shell"),
            "inner_tag": str(args.get("inner_tag") or "inner_shell"),
            "rim_tag": str(args.get("rim_tag") or "shell_rim"),
        }
        return _execute_single_worker_op(args, in_path, out_path, step_op)
    open_faces = str(args.get("open_faces", "bottom"))
    cli_args = [
        "--in", "@IN:in",
        "--out", "@OUT:out",
        "--thickness", str(thickness),
        "--open-faces", open_faces,
    ]
    if not args.get("heal_ssi", True):
        cli_args.append("--no-heal-ssi")
    if not args.get("use_gpu", True):
        cli_args.append("--no-gpu")
    rc, parsed, detail = RUNNER.run_cli("step-shell", cli_args, {"in": in_path}, {"out": out_path})
    if parsed is None:
        raise RuntimeError(f"step-shell failed (rc={rc}): {detail}")
    parsed["out_step_path"] = str(out_path)
    return parsed


def tool_list_viewer_comments(args: Dict[str, Any]) -> Dict[str, Any]:
    reg = ProjectRegistry(runs_dir=get_runs_dir())
    project_id = str(args.get("project_id") or "").strip() or None
    version = str(args.get("version") or "").strip() or None
    part_id = str(args.get("part_id") or "").strip() or None
    model_filter = str(args.get("model") or "").strip() or None
    target_type = str(args.get("target_type") or "").strip() or None
    return reg.list_comments(
        project_id=project_id,
        version=version,
        model=model_filter,
        part_id=part_id,
        target_type=target_type,
    )


def tool_list_projects(args: Dict[str, Any]) -> Dict[str, Any]:
    reg = ProjectRegistry(runs_dir=get_runs_dir())
    include_legacy = bool(args.get("include_legacy", True))
    return reg.list_projects(include_legacy=include_legacy)


def tool_get_version_detail(args: Dict[str, Any]) -> Dict[str, Any]:
    reg = ProjectRegistry(runs_dir=get_runs_dir())
    project_id = str(args["project_id"]).strip()
    version = str(args.get("version") or "").strip() or None
    return reg.get_version_detail(project_id, version)


def tool_run_recipe(args: Dict[str, Any]) -> Dict[str, Any]:
    if "recipe" not in args or args["recipe"] is None:
        raise ValueError("'recipe' (JSON object or path to recipe.json) is required")
    recipe_in = args["recipe"]
    if isinstance(recipe_in, str):
        s = recipe_in.strip()
        if not s.startswith("{"):
            recipe_in = resolve_local_path(s)
    out_dir_raw = str(args.get("out_dir") or "").strip()
    out_dir = resolve_local_path(out_dir_raw) if out_dir_raw else None
    project_id = str(args.get("project_id") or "").strip() or None
    title = str(args.get("title") or "").strip()
    description = str(args.get("description") or "").strip()
    metadata = args.get("metadata") if isinstance(args.get("metadata"), dict) else None

    tol_mode, req_tol = _resolve_tolerance_params(args)

    return sdk_run_recipe(
        recipe_in,
        out_dir=out_dir,
        project_id=project_id,
        title=title,
        description=description,
        metadata=metadata,
        runs_dir=get_runs_dir(),
        tolerance_mode=tol_mode,
        sync_tol_mm=req_tol,
        raise_on_error=False,
    )



def tool_step_extrude(args: Dict[str, Any]) -> Dict[str, Any]:
    out_path = resolve_local_path(args["out_step_path"])
    distance = float(args.get("distance_mm", 10.0))
    cli_args = ["--out", "@OUT:out", "--distance", str(distance)]
    if args.get("symmetric", False):
        cli_args.append("--symmetric")
    if args.get("direction") is not None:
        cli_args.extend(["--dir", _format_vec3(args["direction"], "direction")])
    if "offset_2d_mm" in args and args["offset_2d_mm"] is not None:
        cli_args.extend(["--offset-2d", str(float(args["offset_2d_mm"]))])
    if args.get("offset_join"):
        cli_args.extend(["--offset-join", str(args["offset_join"])])

    out_files: Dict[str, Path] = {"out": out_path}
    if args.get("stl_out_path"):
        stl_out = resolve_local_path(args["stl_out_path"])
        out_files["stl"] = stl_out
        cli_args.extend(["--stl-out", "@OUT:stl"])

    tmp_prof_dir: Optional[tempfile.TemporaryDirectory[str]] = None
    in_files: Dict[str, Path] = {}
    try:
        if args.get("profile") is not None:
            tmp_prof_dir = tempfile.TemporaryDirectory(prefix="cegis_mcp_prof_")
            prof_file = Path(tmp_prof_dir.name) / "profile.json"
            prof_val = args["profile"]
            prof_txt = prof_val if isinstance(prof_val, str) else json.dumps(prof_val, ensure_ascii=False)
            prof_file.write_text(prof_txt, encoding="utf-8")
            in_files["prof"] = prof_file
            cli_args.extend(["--profile", "@IN:prof"])
        elif args.get("profile_path"):
            in_files["prof"] = resolve_local_path(args["profile_path"])
            cli_args.extend(["--profile", "@IN:prof"])
        else:
            raise ValueError("Either 'profile' (object/JSON) or 'profile_path' is required for step_extrude")

        rc, parsed, detail = RUNNER.run_cli("step-extrude", cli_args, in_files, out_files)
        if parsed is None:
            raise RuntimeError(f"step-extrude failed (rc={rc}): {detail}")
        parsed["out_step_path"] = str(out_path)
        if "stl" in out_files:
            parsed["stl_out_path"] = str(out_files["stl"])
        return parsed
    finally:
        if tmp_prof_dir is not None:
            tmp_prof_dir.cleanup()


def tool_step_transform(args: Dict[str, Any]) -> Dict[str, Any]:
    in_path = resolve_local_path(args["in_step_path"])
    out_path = resolve_local_path(args["out_step_path"])
    mode = str(args.get("mode", "rigid")).strip().lower()
    cli_args = ["--in", "@IN:in", "--out", "@OUT:out", "--mode", mode]
    if args.get("translate") is not None:
        cli_args.extend(["--translate", _format_vec3(args["translate"], "translate")])
    if args.get("rotate_rad") is not None:
        cli_args.extend(["--rotate-rad", str(float(args["rotate_rad"]))])
    elif args.get("rotate_deg") is not None:
        cli_args.extend(["--rotate-deg", str(float(args["rotate_deg"]))])
    if args.get("axis") is not None:
        cli_args.extend(["--axis", _format_vec3(args["axis"], "axis")])
    if args.get("axis_origin") is not None:
        cli_args.extend(["--axis-origin", _format_vec3(args["axis_origin"], "axis_origin")])
    if args.get("matrix") is not None:
        mat = args["matrix"]
        if isinstance(mat, list) and len(mat) == 4 and all(isinstance(r, list) and len(r) == 4 for r in mat):
            flat = [float(x) for r in mat for x in r]
        elif isinstance(mat, list) and len(mat) == 16:
            flat = [float(x) for x in mat]
        else:
            raise ValueError("'matrix' must be a 16-number array or 4x4 nested array")
        cli_args.extend(["--matrix", ",".join(str(x) for x in flat)])
    if args.get("mirror_plane"):
        cli_args.extend(["--mirror-plane", str(args["mirror_plane"])])
    if args.get("mirror_normal") is not None:
        cli_args.extend(["--mirror-normal", _format_vec3(args["mirror_normal"], "mirror_normal")])
    if args.get("mirror_origin") is not None:
        cli_args.extend(["--mirror-origin", _format_vec3(args["mirror_origin"], "mirror_origin")])
    if args.get("scale") is not None:
        sc = args["scale"]
        sc_str = str(float(sc)) if isinstance(sc, (int, float)) else _format_vec3(sc, "scale")
        cli_args.extend(["--scale", sc_str])
    if args.get("center") is not None:
        cli_args.extend(["--center", _format_vec3(args["center"], "center")])
    if not args.get("heal_ssi", True):
        cli_args.append("--no-heal-ssi")

    rc, parsed, detail = RUNNER.run_cli("step-transform", cli_args, {"in": in_path}, {"out": out_path})
    if parsed is None:
        raise RuntimeError(f"step-transform failed (rc={rc}): {detail}")
    parsed["out_step_path"] = str(out_path)
    return parsed


def tool_step_chamfer(args: Dict[str, Any]) -> Dict[str, Any]:
    in_path = resolve_local_path(args["in_step_path"])
    out_path = resolve_local_path(args["out_step_path"])
    d1 = float(args.get("distance1_mm", args.get("distance_mm", 0.5)))
    cli_args = ["--in", "@IN:in", "--out", "@OUT:out", "--d1", str(d1)]
    if args.get("distance2_mm") is not None:
        cli_args.extend(["--d2", str(float(args["distance2_mm"]))])
    if args.get("select") is not None or args.get("feature_tag") or isinstance(args.get("edges"), dict):
        step_op = {
            "cmd": "chamfer",
            "in": "h_in",
            "out": "h_out",
            "distance1_mm": d1,
            "select": args["select"] if args.get("select") is not None else args.get("edges", "auto-outer-rim"),
            "feature_tag": str(args.get("feature_tag") or ""),
        }
        if args.get("distance2_mm") is not None:
            step_op["distance2_mm"] = float(args["distance2_mm"])
        if args.get("ref_face_id") is not None:
            step_op["ref_face_id"] = int(args["ref_face_id"])
        return _execute_single_worker_op(args, in_path, out_path, step_op)
    edges = args.get("edges", "auto-outer-rim")
    edges_str = ",".join(str(int(x)) for x in edges) if isinstance(edges, list) else str(edges)
    cli_args.extend(["--edges", edges_str])
    if args.get("ref_face_id") is not None:
        cli_args.extend(["--ref-face", str(int(args["ref_face_id"]))])
    if not args.get("heal_ssi", True):
        cli_args.append("--no-heal-ssi")

    rc, parsed, detail = RUNNER.run_cli("step-chamfer", cli_args, {"in": in_path}, {"out": out_path})
    if parsed is None:
        raise RuntimeError(f"step-chamfer failed (rc={rc}): {detail}")
    parsed["out_step_path"] = str(out_path)
    return parsed


def tool_mass_props(args: Dict[str, Any]) -> Dict[str, Any]:
    raw_p = args.get("step_path") or args.get("in_step_path")
    if not raw_p:
        raise ValueError("'step_path' is required for mass_props")
    in_path = resolve_local_path(str(raw_p))
    density = float(args.get("density_g_cm3", 0.0))
    cli_args = ["--in", "@IN:in", "--density", str(density)]
    if not args.get("heal_ssi", True):
        cli_args.append("--no-heal-ssi")
    rc, parsed, detail = RUNNER.run_cli("step-mass-props", cli_args, {"in": in_path}, {})
    if parsed is None:
        raise RuntimeError(f"step-mass-props failed (rc={rc}): {detail}")
    return parsed


def tool_audit_assembly(args: Dict[str, Any]) -> Dict[str, Any]:
    args = {k: v for k, v in args.items() if v is not None}
    raw_parts = args.get("parts")
    if not isinstance(raw_parts, list) or not raw_parts:
        raise ValueError("'parts' must be a non-empty list of STEP paths or {'part_id', 'step_path'} objects")
    in_files: Dict[str, Path] = {}
    cli_args: List[str] = []
    for idx, item in enumerate(raw_parts):
        key = f"p{idx}"
        if isinstance(item, str):
            lp = resolve_local_path(item)
            pid = lp.stem
        elif isinstance(item, dict):
            rp = item.get("step_path") or item.get("path")
            if not rp:
                raise ValueError(f"Part entry {idx} missing 'step_path'/'path'")
            lp = resolve_local_path(str(rp))
            pid = str(item.get("part_id") or item.get("id") or lp.stem).strip()
        else:
            raise ValueError(f"Invalid part entry at index {idx}: {item!r}")
        in_files[key] = lp
        cli_args.extend(["--part", f"{pid}=@IN:{key}"])
        if isinstance(item, dict):
            placement = {k: item[k] for k in ("translate_mm", "density_g_cm3") if item.get(k) is not None}
            if placement:
                cli_args.extend(["--part-options", json.dumps(placement, allow_nan=False)])

    if args.get("include_clear") is not None:
        cli_args.append("--include-clear" if _probe_bool(args, "include_clear", False) else "--no-include-clear")
    for pair in args.get("query_pairs") or []:
        if isinstance(pair, dict):
            pair = [pair.get("part_a"), pair.get("part_b")]
        if (not isinstance(pair, (tuple, list)) or len(pair) != 2
                or any(not isinstance(x, str) or not x or ":" in x for x in pair)):
            raise ValueError("query_pairs requires pairs of part IDs without ':'")
        cli_args.extend(["--query-pair", ":".join(pair)])

    cli_args.extend(["--min-gap", str(float(args.get("min_gap_mm", 1e-6)))])
    cli_args.extend(["--max-gap", str(float(args.get("max_gap_mm", 0.15)))])
    if not args.get("heal_ssi", True):
        cli_args.append("--no-heal-ssi")

    rc, parsed, detail = RUNNER.run_cli("step-audit-assembly", cli_args, in_files, {})
    if parsed is None:
        raise RuntimeError(f"step-audit-assembly failed (rc={rc}): {detail}")
    return parsed


def tool_export_stl(args: Dict[str, Any]) -> Dict[str, Any]:
    raw_in = args.get("step_path") or args.get("in_step_path")
    if not raw_in:
        raise ValueError("'step_path' is required for export_stl")
    in_path = resolve_local_path(str(raw_in))
    out_stl = resolve_local_path(str(args.get("out_stl_path") or args["stl_out_path"]))
    cli_args = [
        "--in", "@IN:in",
        "--out", "@OUT:stl",
        "--chord-tol", str(float(args.get("chord_tol_mm", 0.025))),
        "--max-edge-subdiv", str(int(args.get("max_edge_subdiv", 40))),
        "--max-face-grid", str(int(args.get("max_face_grid", 18))),
    ]
    if args.get("header_text"):
        cli_args.extend(["--header", str(args["header_text"])])
    if not args.get("heal_ssi", True):
        cli_args.append("--no-heal-ssi")

    rc, parsed, detail = RUNNER.run_cli("step-export-stl", cli_args, {"in": in_path}, {"stl": out_stl})
    if parsed is None:
        raise RuntimeError(f"step-export-stl failed (rc={rc}): {detail}")
    parsed["out_stl_path"] = str(out_stl)
    return parsed


def tool_step_extract_sheet(args: Dict[str, Any]) -> Dict[str, Any]:
    in_path = resolve_local_path(args.get("in_step_path") or args["step_path"])
    out_path = resolve_local_path(args["out_step_path"])
    cli_args: List[str] = ["--in", "@IN:in", "--out", "@OUT:out"]
    if args.get("normal") is not None:
        cli_args.extend(["--normal", _format_vec3(args["normal"], "normal")])
    if args.get("max_angle_deg") is not None:
        cli_args.extend(["--max-angle", str(float(args["max_angle_deg"]))])
    faces = args.get("faces", "top")
    if isinstance(faces, list):
        faces_str = ",".join(str(x) for x in faces)
    else:
        faces_str = str(faces)
    if args.get("normal") is None or "faces" in args:
        cli_args.extend(["--faces", faces_str])
    if not args.get("heal_ssi", True):
        cli_args.append("--no-heal-ssi")

    rc, parsed, detail = RUNNER.run_cli("step-extract-sheet", cli_args, {"in": in_path}, {"out": out_path})
    if parsed is None:
        raise RuntimeError(f"step-extract-sheet failed (rc={rc}): {detail}")
    parsed["out_step_path"] = str(out_path)
    return parsed


def tool_step_offset_sheet(args: Dict[str, Any]) -> Dict[str, Any]:
    in_path = resolve_local_path(args.get("in_step_path") or args["step_path"])
    out_path = resolve_local_path(args["out_step_path"])
    dist = float(args.get("distance_mm", args.get("offset_mm", 0.0)))
    cli_args: List[str] = ["--in", "@IN:in", "--out", "@OUT:out", "--distance", str(dist)]
    if args.get("grid_n") is not None:
        cli_args.extend(["--grid-n", str(int(args["grid_n"]))])

    rc, parsed, detail = RUNNER.run_cli("step-offset-sheet", cli_args, {"in": in_path}, {"out": out_path})
    if parsed is None:
        raise RuntimeError(f"step-offset-sheet failed (rc={rc}): {detail}")
    parsed["out_step_path"] = str(out_path)
    return parsed


def tool_step_thicken(args: Dict[str, Any]) -> Dict[str, Any]:
    in_path = resolve_local_path(args.get("in_step_path") or args["step_path"])
    out_path = resolve_local_path(args["out_step_path"])
    thick = float(args["thickness_mm"])
    cli_args: List[str] = ["--in", "@IN:in", "--out", "@OUT:out", "--thickness", str(thick)]
    if args.get("symmetric", False):
        cli_args.append("--symmetric")
    if args.get("grid_n") is not None:
        cli_args.extend(["--grid-n", str(int(args["grid_n"]))])

    out_files: Dict[str, Path] = {"out": out_path}
    if args.get("stl_out_path"):
        out_files["stl"] = resolve_local_path(args["stl_out_path"])
        cli_args.extend(["--stl-out", "@OUT:stl"])

    rc, parsed, detail = RUNNER.run_cli("step-thicken", cli_args, {"in": in_path}, out_files)
    if parsed is None:
        raise RuntimeError(f"step-thicken failed (rc={rc}): {detail}")
    parsed["out_step_path"] = str(out_path)
    if "stl" in out_files:
        parsed["stl_out_path"] = str(out_files["stl"])
    return parsed


def tool_step_split_body(args: Dict[str, Any]) -> Dict[str, Any]:
    in_path = resolve_local_path(args.get("in_step_path") or args["step_path"])
    keep = str(args.get("keep", "both")).strip().lower()
    cli_args: List[str] = ["--in", "@IN:in", "--keep", keep]
    in_files: Dict[str, Path] = {"in": in_path}
    out_files: Dict[str, Path] = {}

    if args.get("cutter_step_path") or args.get("cutter_path"):
        cpath = resolve_local_path(str(args.get("cutter_step_path") or args["cutter_path"]))
        in_files["cutter"] = cpath
        cli_args.extend(["--cutter-sheet", "@IN:cutter"])
    else:
        if args.get("plane"):
            cli_args.extend(["--plane", str(args["plane"])])
        if args.get("plane_origin") is not None:
            cli_args.extend(["--plane-origin", _format_vec3(args["plane_origin"], "plane_origin")])
        if args.get("plane_normal") is not None:
            cli_args.extend(["--plane-normal", _format_vec3(args["plane_normal"], "plane_normal")])
        if args.get("coord_mm") is not None:
            cli_args.extend(["--coord", str(float(args["coord_mm"]))])

    out_pos_raw = args.get("out_pos_step_path") or args.get("out_pos_path")
    out_neg_raw = args.get("out_neg_step_path") or args.get("out_neg_path")
    out_single_raw = args.get("out_step_path")
    if out_single_raw and not out_pos_raw and not out_neg_raw:
        sp = resolve_local_path(str(out_single_raw))
        if keep in ("positive", "pos"):
            out_pos_raw = str(sp)
        elif keep in ("negative", "neg"):
            out_neg_raw = str(sp)
        else:
            ext = sp.suffix or ".step"
            out_pos_raw = str(sp.parent / f"{sp.stem}_pos{ext}")
            out_neg_raw = str(sp.parent / f"{sp.stem}_neg{ext}")

    if out_pos_raw:
        out_files["pos"] = resolve_local_path(str(out_pos_raw))
        cli_args.extend(["--out-pos", "@OUT:pos"])
    if out_neg_raw:
        out_files["neg"] = resolve_local_path(str(out_neg_raw))
        cli_args.extend(["--out-neg", "@OUT:neg"])

    if not args.get("use_broadphase", True):
        cli_args.append("--no-broadphase")
    if not args.get("heal_ssi", True):
        cli_args.append("--no-heal-ssi")

    rc, parsed, detail = RUNNER.run_cli("step-split-body", cli_args, in_files, out_files)
    if parsed is None:
        raise RuntimeError(f"step-split-body failed (rc={rc}): {detail}")
    if "pos" in out_files:
        parsed["out_pos_step_path"] = str(out_files["pos"])
    if "neg" in out_files:
        parsed["out_neg_step_path"] = str(out_files["neg"])
    return parsed


def tool_step_tube(args: Dict[str, Any]) -> Dict[str, Any]:
    args = {k: v for k, v in args.items() if v is not None}
    outputs = {"out": resolve_local_path(args["out_step_path"])}
    flags = ["--spec", "@IN:spec", "--out", "@OUT:out"]
    if args.get("stl_out_path"):
        outputs["stl"] = resolve_local_path(args["stl_out_path"])
        flags.extend(["--stl-out", "@OUT:stl"])
    with tempfile.TemporaryDirectory(prefix="cegitsu_tube_") as tmp:
        if args.get("spec_path"):
            path = resolve_local_path(args["spec_path"])
        else:
            spec = args.get("spec") or args
            path = Path(tmp) / "tube.json"
            path.write_text(spec if isinstance(spec, str) else json.dumps(spec, allow_nan=False), encoding="utf-8")
        rc, result, detail = RUNNER.run_cli("step-tube", flags, {"spec": path}, outputs)
        if result is None:
            raise RuntimeError(f"step-tube failed (rc={rc}): {detail}")
        result["out_step_path"] = str(outputs["out"])
        if "stl" in outputs:
            result["stl_out_path"] = str(outputs["stl"])
        return result


def tool_step_loft(args: Dict[str, Any]) -> Dict[str, Any]:
    out_path = resolve_local_path(args["out_step_path"])
    cli_args: List[str] = ["--out", "@OUT:out"]
    if "solid" in args:
        cli_args.append("--solid" if args["solid"] else "--sheet")
    if args.get("ruled", False):
        cli_args.append("--ruled")

    out_files: Dict[str, Path] = {"out": out_path}
    if args.get("stl_out_path"):
        out_files["stl"] = resolve_local_path(args["stl_out_path"])
        cli_args.extend(["--stl-out", "@OUT:stl"])

    tmp_dir: Optional[tempfile.TemporaryDirectory[str]] = None
    in_files: Dict[str, Path] = {}
    try:
        if args.get("spec_path"):
            in_files["spec"] = resolve_local_path(str(args["spec_path"]))
            cli_args.extend(["--spec", "@IN:spec"])
        else:
            if args.get("spec") is not None:
                spec_val = args["spec"]
                spec_txt = spec_val if isinstance(spec_val, str) else json.dumps(spec_val, ensure_ascii=False)
            elif args.get("sections") is not None:
                doc: Dict[str, Any] = {
                    "sections": args["sections"],
                    "solid": bool(args.get("solid", True)),
                    "ruled": bool(args.get("ruled", False)),
                }
                if args.get("guide_rails") is not None:
                    doc["guide_rails"] = args["guide_rails"]
                spec_txt = json.dumps(doc, ensure_ascii=False)
            else:
                raise ValueError("step_loft requires 'sections', 'spec', or 'spec_path'")
            tmp_dir = tempfile.TemporaryDirectory(prefix="cegis_mcp_loft_")
            sf = Path(tmp_dir.name) / "loft_spec.json"
            sf.write_text(spec_txt, encoding="utf-8")
            in_files["spec"] = sf
            cli_args.extend(["--spec", "@IN:spec"])

        rc, parsed, detail = RUNNER.run_cli("step-loft", cli_args, in_files, out_files)
        if parsed is None:
            raise RuntimeError(f"step-loft failed (rc={rc}): {detail}")
        parsed["out_step_path"] = str(out_path)
        if "stl" in out_files:
            parsed["stl_out_path"] = str(out_files["stl"])
        return parsed
    finally:
        if tmp_dir is not None:
            tmp_dir.cleanup()


def tool_step_patch(args: Dict[str, Any]) -> Dict[str, Any]:
    out_path = resolve_local_path(args["out_step_path"])
    cli_args: List[str] = ["--out", "@OUT:out"]
    if args.get("force_nurbs", False):
        cli_args.append("--force-nurbs")
    if args.get("thicken_mm") is not None:
        cli_args.extend(["--thicken", str(float(args["thicken_mm"]))])
    if args.get("symmetric", False):
        cli_args.append("--symmetric")

    tmp_dir: Optional[tempfile.TemporaryDirectory[str]] = None
    in_files: Dict[str, Path] = {}
    try:
        if args.get("spec_path"):
            in_files["spec"] = resolve_local_path(str(args["spec_path"]))
            cli_args.extend(["--spec", "@IN:spec"])
        else:
            if args.get("spec") is not None:
                spec_val = args["spec"]
                spec_txt = spec_val if isinstance(spec_val, str) else json.dumps(spec_val, ensure_ascii=False)
            elif args.get("curves") is not None or args.get("boundary") is not None:
                doc = {"curves": args.get("curves") if args.get("curves") is not None else args["boundary"]}
                spec_txt = json.dumps(doc, ensure_ascii=False)
            elif args.get("points_3d") is not None:
                spec_txt = json.dumps({"points_3d": args["points_3d"]}, ensure_ascii=False)
            else:
                raise ValueError("step_patch requires 'curves', 'points_3d', 'spec', or 'spec_path'")
            tmp_dir = tempfile.TemporaryDirectory(prefix="cegis_mcp_patch_")
            sf = Path(tmp_dir.name) / "patch_spec.json"
            sf.write_text(spec_txt, encoding="utf-8")
            in_files["spec"] = sf
            cli_args.extend(["--spec", "@IN:spec"])

        rc, parsed, detail = RUNNER.run_cli("step-patch", cli_args, in_files, {"out": out_path})
        if parsed is None:
            raise RuntimeError(f"step-patch failed (rc={rc}): {detail}")
        parsed["out_step_path"] = str(out_path)
        return parsed
    finally:
        if tmp_dir is not None:
            tmp_dir.cleanup()


def _execute_single_worker_op(
    args: Dict[str, Any],
    in_path: Optional[Path],
    out_path: Optional[Path],
    op_step: Dict[str, Any],
    extra_load_steps: Optional[List[Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    tol_mode, req_tol = _resolve_tolerance_params(args)
    steps: List[Dict[str, Any]] = []
    heal_ssi = bool(args.get("heal_ssi", True))
    if in_path is not None:
        steps.append({"cmd": "load_step", "path": str(in_path), "out": "h_in", "heal_ssi": heal_ssi})
    if extra_load_steps:
        steps.extend(extra_load_steps)
    op_idx = len(steps)
    steps.append(op_step)
    save_idx: Optional[int] = None
    if out_path is not None:
        out_path.parent.mkdir(parents=True, exist_ok=True)
        save_idx = len(steps)
        steps.append({"cmd": "save_step", "handle": str(op_step.get("out") or "h_out"), "path": str(out_path)})

    rep = sdk_run_recipe(
        {"steps": steps, "stop_on_error": True},
        out_dir=out_path.parent if out_path is not None else None,
        runs_dir=get_runs_dir(),
        tolerance_mode=tol_mode,
        sync_tol_mm=req_tol,
        raise_on_error=False,
    )
    step_list = rep.get("steps") if isinstance(rep.get("steps"), list) else []
    if len(step_list) <= op_idx:
        first_err = step_list[-1].get("error") if step_list and isinstance(step_list[-1], dict) else rep.get("error")
        raise RuntimeError(f"Input load failed before operation: {first_err}")

    op_res = dict(step_list[op_idx]) if isinstance(step_list[op_idx], dict) else {"ok": False}
    if save_idx is not None and len(step_list) > save_idx and isinstance(step_list[save_idx], dict):
        sres = step_list[save_idx]
        op_res["out_step_path"] = str(out_path)
        op_res["published"] = bool(sres.get("published", sres.get("ok", False)))
        op_res["committed"] = bool(op_res.get("committed", False) and sres.get("committed", False))
        op_res["oracle_passed"] = bool(op_res.get("oracle_passed", False) and sres.get("oracle_passed", False))
        op_res["max_sync_err_mm"] = max(
            float(op_res.get("max_sync_err_mm") or 0.0),
            float(sres.get("max_sync_err_mm") or 0.0),
        )
        if not sres.get("ok", False):
            op_res["ok"] = False
            op_res["error"] = sres.get("error") or "save_step ExactOracle roundtrip gate rejected output"
    elif out_path is not None:
        op_res["out_step_path"] = str(out_path)
    return op_res


def tool_tag_entities(args: Dict[str, Any]) -> Dict[str, Any]:
    in_path = resolve_local_path(args.get("in_step_path") or args["step_path"])
    out_path = resolve_local_path(args.get("out_step_path") or str(in_path))
    rules = args.get("rules")
    if rules is None:
        single_rule: Dict[str, Any] = {
            "target": str(args.get("target", "face")),
            "select": args.get("select", "all"),
        }
        for k in ("add_tags", "remove_tags", "set_tags", "tags", "tag"):
            if k in args and args[k] is not None:
                single_rule[k] = args[k]
        rules = [single_rule]
    op_step = {"cmd": "tag_entities", "in": "h_in", "out": "h_out", "rules": rules}
    return _execute_single_worker_op(args, in_path, out_path, op_step)


def tool_select_entities(args: Dict[str, Any]) -> Dict[str, Any]:
    in_path = resolve_local_path(args.get("step_path") or args["in_step_path"])
    op_step = {
        "cmd": "select_entities",
        "in": "h_in",
        "target": str(args.get("target", "face")),
        "select": args.get("select", "all"),
    }
    return _execute_single_worker_op(args, in_path, None, op_step)


def tool_cut_clearance_opening(args: Dict[str, Any]) -> Dict[str, Any]:
    from_path = resolve_local_path(args.get("from_body_step_path") or args.get("from_body") or args["in_step_path"])
    target_path = resolve_local_path(args.get("target_step_path") or args["target"])
    out_path = resolve_local_path(args["out_step_path"])
    heal_ssi = bool(args.get("heal_ssi", True))
    extra_loads = [{"cmd": "load_step", "path": str(target_path), "out": "h_target", "heal_ssi": heal_ssi}]
    op_step: Dict[str, Any] = {
        "cmd": "cut_clearance_opening",
        "from_body": "h_in",
        "target": "h_target",
        "out": "h_out",
        "clearance_mm": float(args.get("clearance_mm", 0.25)),
        "sweep_axis": args.get("sweep_axis", "auto"),
        "profile_shape": str(args.get("profile_shape", "silhouette")),
        "offset_join": str(args.get("offset_join", "round")),
        "back_margin_mm": float(args.get("back_margin_mm", 1.0)),
        "front_overcut_mm": float(args.get("front_overcut_mm", 2.0)),
        "feature_tag": str(args.get("feature_tag", "clearance_opening")),
    }
    if args.get("depth_mm") is not None:
        op_step["depth_mm"] = float(args["depth_mm"])
    if args.get("tag_rules") is not None:
        op_step["tag_rules"] = args["tag_rules"]
    return _execute_single_worker_op(args, from_path, out_path, op_step, extra_load_steps=extra_loads)


def tool_place_feature_avoiding(args: Dict[str, Any]) -> Dict[str, Any]:
    feat_path = resolve_local_path(args.get("feature_step_path") or args.get("feature") or args["in_step_path"])
    out_path = resolve_local_path(args["out_step_path"])
    heal_ssi = bool(args.get("heal_ssi", True))

    raw_keepouts = args.get("keepouts") if args.get("keepouts") is not None else args.get("keepout")
    if raw_keepouts is None:
        raise ValueError("place_feature_avoiding requires 'keepout' or 'keepouts'")
    k_items = raw_keepouts if isinstance(raw_keepouts, list) else [raw_keepouts]

    extra_loads: List[Dict[str, Any]] = []
    keepout_refs: List[Dict[str, Any]] = []
    for idx, item in enumerate(k_items):
        kh = f"h_ko_{idx}"
        if isinstance(item, str):
            kp = resolve_local_path(item)
            kid = kp.stem
        elif isinstance(item, dict):
            rp = item.get("step_path") or item.get("path")
            if not rp:
                raise ValueError(f"Keepout entry {idx} missing 'step_path'/'path'")
            kp = resolve_local_path(str(rp))
            kid = str(item.get("id") or item.get("part_id") or kp.stem)
        else:
            raise ValueError(f"Invalid keepout entry at index {idx}: {item!r}")
        extra_loads.append({"cmd": "load_step", "path": str(kp), "out": kh, "heal_ssi": heal_ssi})
        keepout_refs.append({"id": kid, "handle": kh})

    op_step: Dict[str, Any] = {
        "cmd": "place_feature_avoiding",
        "feature": "h_in",
        "keepouts": keepout_refs,
        "out": "h_out",
        "min_clearance_mm": float(args.get("min_clearance_mm", 0.5)),
        "slide_axis": args.get("slide_axis", "X"),
        "max_slide_mm": float(args.get("max_slide_mm", 50.0)),
        "bidirectional": bool(args.get("bidirectional", True)),
        "feature_tag": str(args.get("feature_tag") or ""),
    }
    if args.get("attach_to_step_path"):
        ap = resolve_local_path(str(args["attach_to_step_path"]))
        extra_loads.append({"cmd": "load_step", "path": str(ap), "out": "h_attach", "heal_ssi": heal_ssi})
        op_step["attach_to"] = "h_attach"
    return _execute_single_worker_op(args, feat_path, out_path, op_step, extra_load_steps=extra_loads)


def tool_fillet_max_feasible(args: Dict[str, Any]) -> Dict[str, Any]:
    in_path = resolve_local_path(args.get("in_step_path") or args["step_path"])
    out_path = resolve_local_path(args["out_step_path"])
    op_step: Dict[str, Any] = {
        "cmd": "fillet_max_feasible",
        "in": "h_in",
        "out": "h_out",
        "select": args.get("select", args.get("selector", "auto-outer-rim")),
        "target_r_mm": float(args.get("target_r_mm", 0.5)),
        "min_r_mm": float(args.get("min_r_mm", 0.05)),
        "rel_tol": float(args.get("rel_tol", 0.03)),
        "max_trials": int(args.get("max_trials", 8)),
        "feature_tag": str(args.get("feature_tag") or ""),
    }
    return _execute_single_worker_op(args, in_path, out_path, op_step)


def tool_diagnose_brep(args: Dict[str, Any]) -> Dict[str, Any]:
    in_path = resolve_local_path(args.get("step_path") or args["in_step_path"])
    heal_ssi = bool(args.get("heal_ssi", True))
    extra_loads: List[Dict[str, Any]] = []
    target_refs: List[Dict[str, Any]] = []
    raw_targets = args.get("targets") or args.get("keepouts") or []
    if not isinstance(raw_targets, list):
        raw_targets = [raw_targets]
    for idx, item in enumerate(raw_targets):
        th = f"h_tgt_{idx}"
        if isinstance(item, str):
            tp = resolve_local_path(item)
            tid = tp.stem
        elif isinstance(item, dict):
            rp = item.get("step_path") or item.get("path")
            if not rp:
                raise ValueError(f"Target entry {idx} missing 'step_path'/'path'")
            tp = resolve_local_path(str(rp))
            tid = str(item.get("id") or item.get("part_id") or tp.stem)
        else:
            raise ValueError(f"Invalid target entry at index {idx}: {item!r}")
        extra_loads.append({"cmd": "load_step", "path": str(tp), "out": th, "heal_ssi": heal_ssi})
        target_refs.append({"id": tid, "handle": th})

    op_step: Dict[str, Any] = {
        "cmd": "diagnose_brep",
        "in": "h_in",
        "check_wall_thickness": bool(args.get("check_wall_thickness", True)),
        "check_fillet_feasibility": bool(args.get("check_fillet_feasibility", True)),
        "min_wall_mm": float(args.get("min_wall_mm", 0.8)),
        "min_clearance_mm": float(args.get("min_clearance_mm", 0.25)),
        "probe_fillet_max_r_mm": float(args.get("probe_fillet_max_r_mm", 0.0)),
        "probe_fillet_min_r_mm": float(args.get("probe_fillet_min_r_mm", 0.05)),
    }
    if target_refs:
        op_step["targets"] = target_refs
        op_step["check_clearance"] = True
    if args.get("wall_select") is not None:
        op_step["wall_select"] = args["wall_select"]
    if args.get("fillet_select") is not None:
        op_step["fillet_select"] = args["fillet_select"]
    return _execute_single_worker_op(args, in_path, None, op_step, extra_load_steps=extra_loads)


def tool_run_feature_dag(args: Dict[str, Any]) -> Dict[str, Any]:
    dag_in = args.get("dag")
    if dag_in is None:
        raise ValueError("'dag' (JSON object or path to dag.json) is required")
    if isinstance(dag_in, str) and not dag_in.strip().startswith("{"):
        dag_in = resolve_local_path(dag_in.strip())
    out_dir_raw = str(args.get("out_dir") or "").strip()
    out_dir = resolve_local_path(out_dir_raw) if out_dir_raw else None
    cache_dir_raw = str(args.get("cache_dir") or "").strip()
    cache_dir = resolve_local_path(cache_dir_raw) if cache_dir_raw else None
    project_id = str(args.get("project_id") or "").strip() or None
    param_overrides = args.get("param_overrides") if isinstance(args.get("param_overrides"), dict) else None
    tol_mode, req_tol = _resolve_tolerance_params(args)

    return sdk_run_feature_dag(
        dag_in,
        param_overrides=param_overrides,
        force_rebuild=bool(args.get("force_rebuild", False)),
        cache_dir=cache_dir,
        out_dir=out_dir,
        project_id=project_id,
        title=str(args.get("title") or "").strip(),
        description=str(args.get("description") or "").strip(),
        metadata=args.get("metadata") if isinstance(args.get("metadata"), dict) else None,
        runs_dir=get_runs_dir(),
        tolerance_mode=tol_mode,
        sync_tol_mm=req_tol,
        raise_on_error=False,
    )


TOOLS: List[Dict[str, Any]] = [
    {
        "name": "inspect_brep",
        "description": (
            "Measure STEP dimensions and structure in milliseconds on small parts. Get per-face 3D BBox "
            "(aabb_min/aabb_max), cylindrical hole, pin, boss and fillet radius_mm and axis_origin/axis_dir, "
            "outward_normal, area_mm2, global BBox, volume and ExactOracle validity. Filter faces by spatial ROI "
            "bbox, surface_kinds, face_ids and min_area_mm2/max_area_mm2, then limit with max_faces. "
            "include_edges=false keeps results compact. Try heal_ssi=false for fast read-only measurement "
            "(<0.5 s possible on large external STEP assemblies). Exact 1:1 face_id/edge_id match with the "
            "3D viewer (export-viewer-mesh). No CadQuery/OCP needed."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "step_path": {"type": "string", "description": "Input AP214/AP242 STEP file."},
                "bbox": {"type": "array", "items": {"type": "number"}, "minItems": 6, "maxItems": 6,
                         "description": "Keep faces intersecting [xmin,ymin,zmin,xmax,ymax,zmax] mm by AABB. Audit and stats always cover the full model."},
                "surface_kinds": {"oneOf": [{"type": "string"}, {"type": "array", "minItems": 1, "items": {"type": "string"}}],
                                  "description": "Case-insensitive surface names such as plane, cylinder, cone, sphere, torus, bspline, revolution, extrusion or offset."},
                "min_area_mm2": {"type": "number", "minimum": 0, "description": "Inclusive minimum face area in mm²."},
                "max_area_mm2": {"type": "number", "minimum": 0, "description": "Inclusive maximum face area in mm²."},
                "face_ids": {"type": "array", "minItems": 1, "items": {"type": "integer", "minimum": 0},
                             "description": "Keep these viewer face IDs."},
                "max_faces": {"type": "integer", "minimum": 1, "description": "Limit faces in ascending ID order. See total_matching_faces and truncated."},
                "include_edges": {"type": "boolean", "default": False, "description": "Include adjacent edges with dihedral angles and convexity."},
                "heal_ssi": {"type": "boolean", "default": True, "description": "Disable intersection healing to measure the original STEP geometry."},
            },
            "required": ["step_path"],
        },
    },
    {
        "name": "ray_probe",
        "description": (
            "Measure exact 3D point-to-surface distance along any ray, with entry/exit face_id (1:1 with viewer "
            "face_id), outward normal and paired wall_segments reporting thickness_mm. No external Python CAD "
            "libraries needed. Use heal_ssi=false for fast read-only probing."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "step_path": {"type": "string", "description": "Input STEP part or assembly."},
                "origin": {"type": "array", "items": {"type": "number"}, "minItems": 3, "maxItems": 3,
                           "description": "Ray origin [x,y,z] in mm."},
                "direction": {"type": "array", "items": {"type": "number"}, "minItems": 3, "maxItems": 3,
                              "description": "Nonzero ray direction [dx,dy,dz]."},
                "both_ways": {"type": "boolean", "default": False, "description": "Also probe the opposite direction."},
                "heal_ssi": {"type": "boolean", "default": True, "description": "Heal surface intersections before probing."},
            },
            "required": ["step_path", "origin", "direction"],
        },
    },
    {
        "name": "slice_svg",
        "description": (
            "Fast X/Y/Z cross-section metrology on one plane (coord_mm) or several (coords_mm). Get structured "
            "JSON with closed 2D loops, exact polygon bbox_2d, width_mm, height_mm, area_mm2, perimeter_mm, "
            "is_hole, net_area_mm2 and intersecting face_ids (1:1 with viewer face_id). Curved sections use "
            "surface-refined polygon samples. Omit svg_out_path for numeric JSON with no SVG disk write."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "step_path": {"type": "string", "description": "Input STEP part or assembly."},
                "axis": {"type": "string", "enum": ["X", "Y", "Z"], "default": "X", "description": "Axis normal to each section plane."},
                "coord_mm": {"type": "number", "description": "Single plane coordinate in mm. Supply this or coords_mm."},
                "coords_mm": {"type": "array", "items": {"type": "number"}, "minItems": 1,
                              "description": "Plane coordinates in mm. Sections follow input order and share one audit."},
                "svg_out_path": {"type": "string", "description": "Optional annotated SVG output path for one plane only."},
                "heal_ssi": {"type": "boolean", "default": True, "description": "Heal surface intersections before sectioning."},
            },
            "required": ["step_path"],
        },
    },
    {
        "name": "check_danger_band",
        "description": "Pre-commit Danger-Band detector checking for near-parallel/coaxial sliver gaps or offsets in (1e-6, 0.15 mm] between two STEP solids, returning snap_flush vectors.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "a_step_path": {"type": "string"},
                "b_step_path": {"type": "string"},
                "min_gap_mm": {"type": "number", "default": 1e-6},
                "max_gap_mm": {"type": "number", "default": 0.15},
                "snap_out_path": {"type": "string"},
                "heal_ssi": {"type": "boolean", "default": True},
            },
            "required": ["a_step_path", "b_step_path"],
        },
    },
    {
        "name": "step_roundtrip",
        "description": "Losslessly load an AP214/AP242 STEP file, optionally heal transverse Krawczyk SSI edges, audit via ExactOracle, commit RealizationBuffer, and re-export AP242 STEP.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "in_step_path": {"type": "string"},
                "out_step_path": {"type": "string"},
                "heal_ssi": {"type": "boolean", "default": True},
            },
            "required": ["in_step_path", "out_step_path"],
        },
    },
    {
        "name": "step_boolean",
        "description": "Certified STEP Boolean (union/difference/intersect) guarded by the pre-commit Danger-Band gate (1e-6 < gap <= 0.15 mm). Blocks with snap_flush recommendations unless auto_snap_flush=true.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "a_step_path": {"type": "string"},
                "b_step_path": {"type": "string"},
                "op": {"type": "string", "enum": ["union", "difference", "intersect"], "default": "difference"},
                "out_step_path": {"type": "string"},
                "auto_snap_flush": {"type": "boolean", "default": False},
                "allow_danger_band": {"type": "boolean", "default": False},
                "min_gap_mm": {"type": "number", "default": 1e-6},
                "max_gap_mm": {"type": "number", "default": 0.15},
                "heal_ssi": {"type": "boolean", "default": True},
                "use_gpu": {"type": "boolean", "default": True},
            },
            "required": ["a_step_path", "b_step_path", "op", "out_step_path"],
        },
    },
    {
        "name": "boolean_feature_constrained",
        "description": "Constraint-first parametric Boolean (box pad/pocket or cylindrical hole/boss) anchored directly to exact solid carriers using symbolic on_face, up_to_face, and flush_with constraints.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "in_step_path": {"type": "string"},
                "out_step_path": {"type": "string"},
                "op": {"type": "string", "enum": ["union", "difference", "intersect"], "default": "difference"},
                "shape": {"type": "string", "enum": ["cylinder", "box"], "default": "cylinder"},
                "on_face": {"type": "string", "default": "top"},
                "up_to_face": {"type": "string"},
                "through_all": {"type": "boolean", "default": False},
                "depth_mm": {"type": "number", "default": 5.0},
                "embed_mm": {"type": "number", "default": 0.0},
                "flush_with": {
                    "oneOf": [
                        {"type": "string"},
                        {"type": "array", "items": {"type": "string"}},
                    ]
                },
                "width_mm": {"type": "number", "default": 4.0},
                "length_mm": {"type": "number", "default": 4.0},
                "radius_mm": {"type": "number", "default": 2.0},
                "offset_u_mm": {"type": "number", "default": 0.0},
                "offset_v_mm": {"type": "number", "default": 0.0},
                "heal_ssi": {"type": "boolean", "default": True},
                "use_gpu": {"type": "boolean", "default": True},
            },
            "required": ["in_step_path", "out_step_path", "op", "shape", "on_face"],
        },
    },
    {
        "name": "step_fillet",
        "description": "Apply pure-blood C++20/CUDA certified Rolling-Ball fillet (including FlatCorner limiting normals) to a STEP B-Rep and audit with ExactOracle.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "in_step_path": {"type": "string"},
                "out_step_path": {"type": "string"},
                "radius_mm": {"type": "number", "default": 0.5},
                "edges": {"type": "string", "default": "auto-outer-rim"},
                "select": {"description": "Optional relational edge selector query (e.g. {'between': ['top_outer', 'side_btn_cutout'], 'parallel_to': 'X'})."},
                "feature_tag": {"type": "string", "description": "Optional persistent semantic tag stamped onto created fillet blend faces."},
            },
            "required": ["in_step_path", "out_step_path"],
        },
    },
    {
        "name": "step_shell",
        "description": "Apply pure-blood C++20/CUDA certified thin-wall shell/offset to a STEP B-Rep with ExactOracle audit and open-face rim synthesis.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "in_step_path": {"type": "string"},
                "out_step_path": {"type": "string"},
                "thickness_mm": {"type": "number", "default": -1.2},
                "open_faces": {"description": "Face selector string ('bottom', 'bottom_open') or relational face query object.", "default": "bottom"},
                "select": {"description": "Optional relational face selector query for open faces."},
                "outer_tag": {"type": "string", "default": "outer_shell"},
                "inner_tag": {"type": "string", "default": "inner_shell"},
                "rim_tag": {"type": "string", "default": "shell_rim"},
                "heal_ssi": {"type": "boolean", "default": True},
                "use_gpu": {"type": "boolean", "default": True},
            },
            "required": ["in_step_path", "out_step_path", "thickness_mm"],
        },
    },
    {
        "name": "list_viewer_comments",
        "description": "Read 3D Face/Edge review comment pins (with part_id) and saved annotated/raw screenshot PNG absolute paths for a Project x Version (or legacy runs/viewer_comments.json).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "project_id": {"type": "string", "description": "Optional registered project_id."},
                "version": {"type": "string", "description": "Optional version tag (e.g. 'v0001' or 'latest')."},
                "part_id": {"type": "string", "description": "Optional part_id filter."},
                "model": {"type": "string", "description": "Optional legacy STEP filename or path filter."},
                "target_type": {"type": "string", "enum": ["face", "edge", "screenshot"]},
            },
        },
    },
    {
        "name": "list_projects",
        "description": "List all registered Project x Version CAD assemblies under runs/projects/ (plus legacy runs/*.step models) with absolute directory and manifest paths.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "include_legacy": {"type": "boolean", "default": True},
            },
        },
    },
    {
        "name": "get_version_detail",
        "description": "Retrieve full details and absolute filesystem paths (manifest.json, recipe.json, audit.json, comments.json, parts/*.step, screenshots/*_annotated.png) for a project version.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "project_id": {"type": "string", "description": "Target project_id."},
                "version": {"type": "string", "description": "Version tag such as 'v0001' or 'latest' (defaults to latest)."},
            },
            "required": ["project_id"],
        },
    },
    {
        "name": "run_recipe",
        "description": "Execute a multi-step B-Rep JSON recipe in-memory in a single cegis_brep process with ExactOracle (<= 1e-6 mm) checks on every step. When project_id (and optional title) is provided, automatically commits all STEP output parts to runs/projects/<project_id>/versions/vNNNN/ iff every part passes ExactOracle.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "recipe": {
                    "description": "Recipe JSON object (containing 'steps': [...]) or path to a recipe.json file.",
                    "oneOf": [
                        {"type": "object"},
                        {"type": "string"},
                    ],
                },
                "out_dir": {
                    "type": "string",
                    "description": "Optional output directory for relative paths in save_step / slice_svg / export_viewer_mesh.",
                },
                "project_id": {
                    "type": "string",
                    "description": "Optional Project x Version registry project_id; auto-commits a new vNNNN version when all parts pass ExactOracle.",
                },
                "title": {
                    "type": "string",
                    "description": "Optional human-readable title/summary stored on the committed project version.",
                },
                "description": {
                    "type": "string",
                    "description": "Optional detailed description stored on the committed project version.",
                },
                "metadata": {
                    "type": "object",
                    "description": "Optional extra metadata object saved in manifest.json.",
                },
            },
            "required": ["recipe"],
        },
    },
    {
        "name": "step_extrude",
        "description": "Extrude a 2D closed profile (outer loop + optional inner through-hole loops with line, arc, rational/non-rational NURBS segments, and optional offset_2d_mm) on an arbitrary workplane into an ExactOracle-certified AP242 STEP solid.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "profile": {
                    "description": "2D profile JSON object or JSON string.",
                    "oneOf": [{"type": "object"}, {"type": "string"}],
                },
                "profile_path": {"type": "string", "description": "Path to a 2D profile JSON file."},
                "out_step_path": {"type": "string"},
                "stl_out_path": {"type": "string"},
                "distance_mm": {"type": "number", "default": 10.0},
                "symmetric": {"type": "boolean", "default": False},
                "direction": {"type": "array", "items": {"type": "number"}, "minItems": 3, "maxItems": 3},
                "offset_2d_mm": {"type": "number", "default": 0.0},
                "offset_join": {"type": "string", "enum": ["round", "miter"], "default": "round"},
            },
            "required": ["out_step_path"],
        },
    },
    {
        "name": "step_transform",
        "description": "Apply exact spatial rigid transformation (translate, arbitrary-axis rotation, 4x4 matrix), arbitrary-plane reflection (mode='mirror' with full face/loop/edge re-orientation), or isotropic/anisotropic scaling (mode='scale' with exact rational NURBS promotion) to a STEP solid.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "in_step_path": {"type": "string"},
                "out_step_path": {"type": "string"},
                "mode": {"type": "string", "enum": ["rigid", "mirror", "scale"], "default": "rigid"},
                "translate": {"type": "array", "items": {"type": "number"}, "minItems": 3, "maxItems": 3},
                "rotate_deg": {"type": "number"},
                "rotate_rad": {"type": "number"},
                "axis": {"type": "array", "items": {"type": "number"}, "minItems": 3, "maxItems": 3},
                "axis_origin": {"type": "array", "items": {"type": "number"}, "minItems": 3, "maxItems": 3},
                "matrix": {"type": "array", "items": {"type": "number"}, "description": "Flat 16-element 4x4 row-major transform matrix."},
                "mirror_plane": {"type": "string", "enum": ["yz", "xz", "xy"]},
                "mirror_normal": {"type": "array", "items": {"type": "number"}, "minItems": 3, "maxItems": 3},
                "mirror_origin": {"type": "array", "items": {"type": "number"}, "minItems": 3, "maxItems": 3},
                "scale": {
                    "oneOf": [
                        {"type": "number"},
                        {"type": "array", "items": {"type": "number"}, "minItems": 3, "maxItems": 3},
                    ]
                },
                "center": {"type": "array", "items": {"type": "number"}, "minItems": 3, "maxItems": 3},
                "heal_ssi": {"type": "boolean", "default": True},
            },
            "required": ["in_step_path", "out_step_path"],
        },
    },
    {
        "name": "step_chamfer",
        "description": "Apply symmetric (distance1_mm) or asymmetric 2-distance (distance1_mm, distance2_mm) exact chamfer across planar, cylindrical, or NURBS adjacent edges and audit via ExactOracle (<= 1e-6 mm).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "in_step_path": {"type": "string"},
                "out_step_path": {"type": "string"},
                "distance_mm": {"type": "number", "default": 0.5},
                "distance1_mm": {"type": "number"},
                "distance2_mm": {"type": "number"},
                "edges": {
                    "oneOf": [
                        {"type": "string"},
                        {"type": "array", "items": {"type": "integer"}},
                    ],
                    "default": "auto-outer-rim",
                },
                "ref_face_id": {"type": "integer"},
                "heal_ssi": {"type": "boolean", "default": True},
            },
            "required": ["in_step_path", "out_step_path"],
        },
    },
    {
        "name": "mass_props",
        "description": "Compute high-precision B-Rep mass properties via Divergence Theorem + Gauss-Legendre surface quadrature: volume_mm3, surface_area_mm2, centroid, bbox_min/bbox_max, 3x3 inertia_tensor, and mass_g (when density_g_cm3 > 0).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "step_path": {"type": "string"},
                "density_g_cm3": {"type": "number", "default": 0.0},
                "heal_ssi": {"type": "boolean", "default": True},
            },
            "required": ["step_path"],
        },
    },
    {
        "name": "audit_assembly",
        "description": "Audit translated STEP parts and roll up mass and bounds. Return closest_non_touching_pair, witness coordinates and zero-based viewer face IDs. Clear AABB pairs default to omitted above 12 parts. Use query_pairs to force individual distances. Includes AABB broadphase pruning, Danger-Band sliver gap detection (1e-6 < gap <= 0.15 mm), exact interference_volume_mm3, minimum distance, and status classification (CLEAR / TOUCHING / DANGER_BAND / INTERFERENCE).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "parts": {
                    "type": "array",
                    "items": {
                        "oneOf": [
                            {"type": "string"},
                            {
                                "type": "object",
                                "properties": {
                                    "translate_mm": {"type": "array", "items": {"type": "number"}, "minItems": 3, "maxItems": 3},
                                    "density_g_cm3": {"type": "number", "minimum": 0},
                                    "part_id": {"type": "string"},
                                    "step_path": {"type": "string"},
                                },
                                "required": ["step_path"],
                            },
                        ]
                    },
                },
                "include_clear": {"type": "boolean"},
                "query_pairs": {"type": "array", "items": {"oneOf": [
                    {"type": "array", "items": {"type": "string"}, "minItems": 2, "maxItems": 2},
                    {"type": "object", "properties": {"part_a": {"type": "string"}, "part_b": {"type": "string"}},
                     "required": ["part_a", "part_b"]}]}},
                "min_gap_mm": {"type": "number", "default": 1e-6},
                "max_gap_mm": {"type": "number", "default": 0.15},
                "heal_ssi": {"type": "boolean", "default": True},
            },
            "required": ["parts"],
        },
    },
    {
        "name": "export_stl",
        "description": "Export a certified 2-manifold Watertight Binary STL with exact shared B-Rep edge vertices and pre-output half-edge twin self-verification guaranteeing boundary_edges == 0, non_manifold_edges == 0, and signed_volume_mm3 > 0.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "step_path": {"type": "string"},
                "out_stl_path": {"type": "string"},
                "chord_tol_mm": {"type": "number", "default": 0.025},
                "max_edge_subdiv": {"type": "integer", "default": 40},
                "max_face_grid": {"type": "integer", "default": 18},
                "header_text": {"type": "string"},
                "heal_ssi": {"type": "boolean", "default": True},
            },
            "required": ["step_path", "out_stl_path"],
        },
    },
    {
        "name": "step_extract_sheet",
        "description": "Extract one or more faces (by explicit face IDs, semantic selector 'top'|'bottom'|'largest_nurbs'|'top_nurbs', or normal direction filter) from a STEP solid into an AP242 OPEN_SHELL surface sheet (<= 1e-6 mm sync).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "in_step_path": {"type": "string"},
                "out_step_path": {"type": "string"},
                "faces": {"description": "Face ID, array of Face IDs, or selector string ('top', 'bottom', 'largest_nurbs', 'top_nurbs', '0,2').", "default": "top"},
                "normal": {"type": "array", "items": {"type": "number"}, "minItems": 3, "maxItems": 3},
                "max_angle_deg": {"type": "number", "default": 45.0},
                "heal_ssi": {"type": "boolean", "default": True},
            },
            "required": ["in_step_path", "out_step_path"],
        },
    },
    {
        "name": "step_offset_sheet",
        "description": "Offset an AP242 OPEN_SHELL surface sheet (Plane, Cylinder, Cone, Sphere, Torus, or Rational/Non-Rational NURBS, single- or multi-face) by positive or negative distance_mm with <= 1e-6 mm 3D/PCurve synchronization.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "in_step_path": {"type": "string"},
                "out_step_path": {"type": "string"},
                "distance_mm": {"type": "number"},
                "grid_n": {"type": "integer", "default": 33},
            },
            "required": ["in_step_path", "out_step_path", "distance_mm"],
        },
    },
    {
        "name": "step_thicken",
        "description": "Thicken an open surface sheet (single-face or connected multi-face Plane, analytic, or NURBS sheet) by thickness_mm (one-sided or symmetric) into an ExactOracle-certified watertight CLOSED_SHELL solid.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "in_step_path": {"type": "string"},
                "out_step_path": {"type": "string"},
                "thickness_mm": {"type": "number"},
                "symmetric": {"type": "boolean", "default": False},
                "grid_n": {"type": "integer", "default": 33},
                "stl_out_path": {"type": "string"},
            },
            "required": ["in_step_path", "out_step_path", "thickness_mm"],
        },
    },
    {
        "name": "step_split_body",
        "description": "Split a closed STEP solid by an arbitrary 3D plane or a curved OPEN_SHELL surface sheet (Cylinder, NURBS, etc.) into volume-conserving positive and/or negative ExactOracle-certified watertight solids.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "in_step_path": {"type": "string"},
                "plane": {"type": "string", "description": "'XY', 'YZ', or 'XZ'."},
                "plane_origin": {"type": "array", "items": {"type": "number"}, "minItems": 3, "maxItems": 3},
                "plane_normal": {"type": "array", "items": {"type": "number"}, "minItems": 3, "maxItems": 3},
                "coord_mm": {"type": "number"},
                "cutter_step_path": {"type": "string", "description": "Optional STEP surface sheet used as curved splitting tool."},
                "keep": {"type": "string", "enum": ["both", "positive", "negative"], "default": "both"},
                "out_pos_step_path": {"type": "string"},
                "out_neg_step_path": {"type": "string"},
                "out_step_path": {"type": "string"},
                "use_broadphase": {"type": "boolean", "default": True},
                "heal_ssi": {"type": "boolean", "default": True},
            },
            "required": ["in_step_path"],
        },
    },
    {
        "name": "step_tube",
        "description": "Sweep a solid or hollow circular tube along rounded 3D points or a biarc approximation of a helical spring. Specify radius_mm and either points or helix, or supply a complete spec. Bends must exceed the outer radius. Returns certified STEP, centerline length and volume.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "out_step_path": {"type": "string"}, "stl_out_path": {"type": "string"},
                "spec_path": {"type": "string"}, "spec": {"type": "object"},
                "points": {"type": "array", "items": {"type": "array", "items": {"type": "number"}, "minItems": 3, "maxItems": 3}},
                "radius_mm": {"type": "number"}, "inner_radius_mm": {"type": "number"},
                "bend_radius_mm": {"type": "number"},
                "corner_radii_mm": {"type": "array", "items": {"type": "number"}, "description": "Optional per-vertex bend radii in mm (0 for straight/collinear vertices)."},
                "closed": {"type": "boolean"}, "feature_tag": {"type": "string"},
                "check_self_intersection": {"type": "boolean", "default": True},
                "helix": {"type": "object", "properties": {
                    "origin": {"type": "array", "items": {"type": "number"}, "minItems": 3, "maxItems": 3},
                    "axis": {"type": "array", "items": {"type": "number"}, "minItems": 3, "maxItems": 3},
                    "coil_radius_mm": {"type": "number"}, "pitch_mm": {"type": "number"}, "turns": {"type": "number"},
                    "left_handed": {"type": "boolean"}, "segments_per_turn": {"type": "integer", "minimum": 8, "default": 16}
                }, "required": ["coil_radius_mm", "pitch_mm", "turns"]},
            },
            "required": ["out_step_path"],
        },
    },
    {
        "name": "step_loft",
        "description": "Interpolate 2 or more 3D cross-section profiles (circle, rectangle, polygon, freeform NURBS, differing point counts) and optional 3D guide_rails into an ExactOracle-certified NURBS solid or open surface sheet.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "sections": {"type": "array", "items": {"type": "object"}, "description": "2+ section specs (2D workplane profiles, {'points_3d': [...]}, or {'segments_3d': [...]})."},
                "guide_rails": {"type": "array", "items": {"type": "object"}, "description": "Optional 3D guide rail curves."},
                "spec": {"description": "Full loft JSON object or string."},
                "spec_path": {"type": "string"},
                "solid": {"type": "boolean", "default": True},
                "ruled": {"type": "boolean", "default": False},
                "out_step_path": {"type": "string"},
                "stl_out_path": {"type": "string"},
            },
            "required": ["out_step_path"],
        },
    },
    {
        "name": "step_patch",
        "description": "Build a Coons / Gordon / Thin-Plate / Rational NURBS surface patch (AP242 OPEN_SHELL, or thickened CLOSED_SHELL solid when thicken_mm is set) from a closed 3D boundary loop (3, 4, or N sides of lines/arcs/NURBS) with <= 1e-6 mm boundary sync.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "curves": {"type": "array", "items": {"type": "object"}, "description": "Closed 3D loop of >= 3 curve specs (line, arc, spline, nurbs)."},
                "points_3d": {"type": "array", "items": {"type": "array", "items": {"type": "number"}}},
                "spec": {"description": "Full patch JSON object or string."},
                "spec_path": {"type": "string"},
                "force_nurbs": {"type": "boolean", "default": False},
                "thicken_mm": {"type": "number"},
                "symmetric": {"type": "boolean", "default": False},
                "out_step_path": {"type": "string"},
            },
            "required": ["out_step_path"],
        },
    },
    {
        "name": "tag_entities",
        "description": "Assign, merge, or remove persistent semantic tags on STEP B-Rep faces or edges matched by relational queries (persisted losslessly in standard ISO 10303-42 ADVANCED_FACE/EDGE_CURVE labels and automatically inherited across downstream operations via BOUNDARY_PROVENANCE).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "in_step_path": {"type": "string"},
                "out_step_path": {"type": "string"},
                "rules": {
                    "type": "array",
                    "items": {"type": "object"},
                    "description": "List of tagging rules: [{'target': 'face'|'edge', 'select': <query>, 'add_tags': [...], 'remove_tags': [...], 'set_tags': [...]}].",
                },
                "target": {"type": "string", "enum": ["face", "edge"], "default": "face"},
                "select": {"description": "Single-rule selector query when 'rules' is omitted."},
                "add_tags": {"type": "array", "items": {"type": "string"}},
                "remove_tags": {"type": "array", "items": {"type": "string"}},
                "set_tags": {"type": "array", "items": {"type": "string"}},
                "heal_ssi": {"type": "boolean", "default": True},
            },
            "required": ["in_step_path"],
        },
    },
    {
        "name": "select_entities",
        "description": "Evaluate a relational face or edge query (e.g. {'between': ['top_outer', 'side_btn_cutout'], 'parallel_to': 'X', 'convexity': 'convex'} or {'tag': 'outer_shell', 'normal_parallel_to': '+Z'}) without coordinate/index hardcoding.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "step_path": {"type": "string"},
                "target": {"type": "string", "enum": ["face", "edge"], "default": "face"},
                "select": {"description": "Relational selector query object, tag string, or array."},
                "heal_ssi": {"type": "boolean", "default": True},
            },
            "required": ["step_path", "select"],
        },
    },
    {
        "name": "cut_clearance_opening",
        "description": "Intent-driven clearance cutout: projects target solid's 2D silhouette along sweep_axis (auto-detected from nearest outer wall normal or explicit axis), expands by exact clearance_mm with G1 rounded or miter corners, cuts through from_body, stamps feature_tag onto cutout walls via BOUNDARY_PROVENANCE, and verifies ExactOracle + achieved clearance.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "from_body_step_path": {"type": "string"},
                "target_step_path": {"type": "string"},
                "out_step_path": {"type": "string"},
                "clearance_mm": {"type": "number", "default": 0.25},
                "sweep_axis": {"description": "'auto', '+X'|'-X'|'+Y'|'-Y'|'+Z'|'-Z', or [dx, dy, dz].", "default": "auto"},
                "profile_shape": {"type": "string", "enum": ["silhouette", "rounded_box", "circle"], "default": "silhouette"},
                "offset_join": {"type": "string", "enum": ["round", "miter"], "default": "round"},
                "back_margin_mm": {"type": "number", "default": 1.0},
                "front_overcut_mm": {"type": "number", "default": 2.0},
                "depth_mm": {"type": "number"},
                "feature_tag": {"type": "string", "default": "clearance_opening"},
                "heal_ssi": {"type": "boolean", "default": True},
            },
            "required": ["from_body_step_path", "target_step_path", "out_step_path"],
        },
    },
    {
        "name": "place_feature_avoiding",
        "description": "Constraint solver translating feature along slide_axis by the minimum exact distance needed to maintain >= min_clearance_mm from all keepouts (optionally boolean-unioning onto attach_to_step_path).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "feature_step_path": {"type": "string"},
                "keepouts": {
                    "description": "Keepout STEP path(s) or [{'id': 'pcb', 'step_path': '...'}].",
                    "oneOf": [
                        {"type": "string"},
                        {"type": "array", "items": {"oneOf": [{"type": "string"}, {"type": "object"}]}},
                    ],
                },
                "out_step_path": {"type": "string"},
                "min_clearance_mm": {"type": "number", "default": 0.5},
                "slide_axis": {"description": "'X'|'Y'|'Z' (bidirectional min shift), '+X'|'-X'|..., or [dx,dy,dz].", "default": "X"},
                "max_slide_mm": {"type": "number", "default": 50.0},
                "bidirectional": {"type": "boolean", "default": True},
                "attach_to_step_path": {"type": "string"},
                "feature_tag": {"type": "string"},
                "heal_ssi": {"type": "boolean", "default": True},
            },
            "required": ["feature_step_path", "keepouts", "out_step_path", "slide_axis"],
        },
    },
    {
        "name": "fillet_max_feasible",
        "description": "Single-call C++ bracketed rolling-ball fillet solver: resolves relational edge selector and finds/certifies the maximum ExactOracle-valid fillet radius in [min_r_mm, target_r_mm] without Python trial-and-error loops.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "in_step_path": {"type": "string"},
                "out_step_path": {"type": "string"},
                "select": {"description": "Relational edge selector (e.g. {'between': ['top_outer', 'side_btn_cutout']}) or string.", "default": "auto-outer-rim"},
                "target_r_mm": {"type": "number", "default": 0.5},
                "min_r_mm": {"type": "number", "default": 0.05},
                "rel_tol": {"type": "number", "default": 0.03},
                "max_trials": {"type": "integer", "default": 8},
                "feature_tag": {"type": "string"},
                "heal_ssi": {"type": "boolean", "default": True},
            },
            "required": ["in_step_path", "out_step_path", "target_r_mm"],
        },
    },
    {
        "name": "diagnose_brep",
        "description": (
            "Works directly on untagged external STEP files and tagged STEP models. No semantic tags or "
            "CadQuery/OCP required. Measure inward-ray wall thickness and thin-wall deficit vectors, pairwise "
            "clearance/interference and recommended escape shift vectors against companion targets STEP parts, "
            "and analytical and certified maximum feasible fillet radius."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "step_path": {"type": "string", "description": "Untagged or tagged STEP part to diagnose."},
                "targets": {
                    "type": "array",
                    "items": {"oneOf": [{"type": "string"}, {"type": "object"}]},
                    "description": "Optional companion/keepout STEP bodies for pairwise clearance & interference diagnosis.",
                },
                "check_wall_thickness": {"type": "boolean", "default": True, "description": "Cast inward rays from selected faces."},
                "min_wall_mm": {"type": "number", "default": 0.8, "description": "Thickness threshold for wall deficit vectors in mm."},
                "wall_select": {"description": "Optional face selector filtering wall-thickness probes."},
                "min_clearance_mm": {"type": "number", "default": 0.25, "description": "Required clearance to targets in mm."},
                "check_fillet_feasibility": {"type": "boolean", "default": True, "description": "Estimate feasible radii for selected edges."},
                "fillet_select": {"description": "Optional edge selector filtering fillet feasibility analysis."},
                "probe_fillet_max_r_mm": {"type": "number", "default": 0.0, "description": "When > 0, runs in-memory certified binary-search probe up to this radius."},
                "probe_fillet_min_r_mm": {"type": "number", "default": 0.05, "description": "Lower bound for certified radius search in mm."},
                "heal_ssi": {"type": "boolean", "default": True, "description": "Heal surface intersections before diagnostics."},
            },
            "required": ["step_path"],
        },
    },
    {
        "name": "run_feature_dag",
        "description": "Execute a parameterized declarative Feature DAG ('params' + 'nodes' with '@node:<id>' dependencies + 'outputs') with content-addressed Merkle SHA-256 caching so parameter overrides only rebuild downstream dirty nodes.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "dag": {
                    "description": "DAG JSON object or path to dag.json.",
                    "oneOf": [{"type": "object"}, {"type": "string"}],
                },
                "param_overrides": {"type": "object", "description": "Optional parameter overrides applied on top of dag.params."},
                "force_rebuild": {"type": "boolean", "default": False},
                "cache_dir": {"type": "string"},
                "out_dir": {"type": "string"},
                "project_id": {"type": "string"},
                "title": {"type": "string"},
                "description": {"type": "string"},
                "metadata": {"type": "object"},
            },
            "required": ["dag"],
        },
    },
]

_TOLERANCE_SCHEMA_PROPERTIES: Dict[str, Any] = {
    "tolerance_mode": {
        "type": "string",
        "enum": ["strict", "standard", "tolerant"],
        "default": "standard",
        "description": (
            "Geometric sync tolerance preset. 'standard' (default, 1e-5 mm; recommended everyday band 1e-5..1e-4 mm); "
            "'strict' (1e-6 mm minimum floor, not recommended for everyday speed); "
            "'tolerant' (1e-3 mm fastest draft, capped at 1e-2 mm). Topological invariants are never loosened."
        ),
    },
    "sync_tol_mm": {
        "type": "number",
        "default": 1.0e-5,
        "minimum": 1.0e-6,
        "maximum": 1.0e-2,
        "description": (
            "Geometric sync tolerance in mm (default 1e-5, allowed [1e-6, 1e-2]). "
            "5-tier guideline: 1e-6 = min (not recommended, slow heavy healing); "
            "1e-5 = everyday recommended min (default, Parasolid-grade); "
            "1e-4 = everyday recommended max (fast external STEP); "
            "1e-3 = fastest draft (not recommended); "
            "1e-2 = max ceiling (not recommended; >1e-2 rejected)."
        ),
    },
}

for _tool_def in TOOLS:
    if _tool_def.get("name") not in NON_GEOMETRY_TOOLS:
        _schema = _tool_def.setdefault("inputSchema", {"type": "object", "properties": {}})
        _props = _schema.setdefault("properties", {})
        for _k, _v in _TOLERANCE_SCHEMA_PROPERTIES.items():
            _props.setdefault(_k, dict(_v))

TOOL_HANDLERS = {
    "inspect_brep": tool_inspect_brep,
    "ray_probe": tool_ray_probe,
    "slice_svg": tool_slice_svg,
    "check_danger_band": tool_check_danger_band,
    "step_roundtrip": tool_step_roundtrip,
    "step_boolean": tool_step_boolean,
    "boolean_feature_constrained": tool_boolean_feature_constrained,
    "step_fillet": tool_step_fillet,
    "step_shell": tool_step_shell,
    "list_viewer_comments": tool_list_viewer_comments,
    "list_projects": tool_list_projects,
    "get_version_detail": tool_get_version_detail,
    "run_recipe": tool_run_recipe,
    "step_extrude": tool_step_extrude,
    "step_transform": tool_step_transform,
    "step_chamfer": tool_step_chamfer,
    "mass_props": tool_mass_props,
    "audit_assembly": tool_audit_assembly,
    "export_stl": tool_export_stl,
    "step_extract_sheet": tool_step_extract_sheet,
    "step_offset_sheet": tool_step_offset_sheet,
    "step_thicken": tool_step_thicken,
    "step_split_body": tool_step_split_body,
    "step_tube": tool_step_tube,
    "step_loft": tool_step_loft,
    "step_patch": tool_step_patch,
    "tag_entities": tool_tag_entities,
    "select_entities": tool_select_entities,
    "cut_clearance_opening": tool_cut_clearance_opening,
    "place_feature_avoiding": tool_place_feature_avoiding,
    "fillet_max_feasible": tool_fillet_max_feasible,
    "diagnose_brep": tool_diagnose_brep,
    "run_feature_dag": tool_run_feature_dag,
}


def _read_frame(stdin_buf: Any) -> Tuple[Optional[bytes], str]:
    while True:
        line = stdin_buf.readline()
        if not line:
            return None, "line"
        stripped = line.strip()
        if not stripped:
            continue
        if stripped.lower().startswith((b"content-length:", b"content-type:")):
            headers: Dict[str, str] = {}
            while line not in (b"\r\n", b"\n"):
                if not line.endswith(b"\n"):
                    raise ValueError("Truncated MCP frame")
                key, value = line.decode("utf-8").split(":", 1)
                headers[key.strip().lower()] = value.strip()
                line = stdin_buf.readline()
            if "content-length" not in headers:
                raise ValueError("Missing Content-Length")
            length = int(headers["content-length"])
            if length < 0:
                raise ValueError("Negative Content-Length")
            payload = stdin_buf.read(length)
            if len(payload) != length:
                raise ValueError("Truncated MCP frame")
            return payload, "lsp"
        return stripped, "line"


def _reject_constant(value: str) -> None:
    raise ValueError(f"Invalid JSON constant: {value}")


def _write_message(stdout_buf: Any, msg: Dict[str, Any], framing: str) -> None:
    raw = json.dumps(msg, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
    if framing == "lsp":
        header = f"Content-Length: {len(raw)}\r\n\r\n".encode("utf-8")
        stdout_buf.write(header + raw)
    else:
        stdout_buf.write(raw + b"\n")
    stdout_buf.flush()


def _rpc_error(req_id: Any, code: int, message: str) -> Dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}}


def handle_rpc(req: Any) -> Optional[Dict[str, Any]]:
    if not isinstance(req, dict) or req.get("jsonrpc") != "2.0":
        return _rpc_error(None, -32600, "Invalid Request")
    req_id = req.get("id")
    if (
        isinstance(req_id, bool)
        or not isinstance(req_id, (str, int, float, type(None)))
        or (isinstance(req_id, float) and not math.isfinite(req_id))
    ):
        return _rpc_error(None, -32600, "Invalid Request")
    method = req.get("method")
    if not isinstance(method, str) or not method:
        return _rpc_error(req_id, -32600, "Invalid Request")
    is_notification = "id" not in req
    if is_notification:
        return None

    params = req.get("params")
    if params is None:
        params = {}
    if not isinstance(params, dict):
        return _rpc_error(req_id, -32602, "Invalid params")

    if method == "initialize":
        proto = params.get("protocolVersion", "2024-11-05")
        if not isinstance(proto, str) or not proto:
            return _rpc_error(req_id, -32602, "Invalid params")
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": proto,
                "capabilities": {"tools": {"listChanged": False}},
                "serverInfo": {"name": MCP_SERVER_NAME, "version": MCP_SERVER_VERSION},
            },
        }

    if method == "ping":
        return {"jsonrpc": "2.0", "id": req_id, "result": {}}

    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOLS}}

    if method == "tools/call":
        name = params.get("name")
        arguments = params.get("arguments")
        if arguments is None:
            arguments = {}
        if not isinstance(name, str) or not name or not isinstance(arguments, dict):
            return _rpc_error(req_id, -32602, "Invalid params")
        handler = TOOL_HANDLERS.get(name)
        if handler is None:
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": json.dumps({"error": f"Unknown tool: {name}"})}],
                    "isError": True,
                },
            }
        tol_mode = "standard"
        req_tol = DEFAULT_SYNC_TOL_MM
        try:
            tol_mode, req_tol = _resolve_tolerance_params(arguments)
            if name in NON_GEOMETRY_TOOLS:
                res = handler(arguments)
            else:
                with RUNNER.tolerance_scope(tol_mode, req_tol):
                    res = handler(arguments)
            stamped = _stamp_tolerance_fields(name, res, tol_mode, req_tol)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": json.dumps(stamped, ensure_ascii=False)}],
                    "isError": any(
                        stamped.get(k) is False
                        for k in ("ok", "committed", "registry_committed", "watertight_certified")
                    ),
                },
            }
        except Exception as exc:
            tier, rec_band = _classify_tolerance_tier(req_tol)
            err_payload = {
                "error": str(exc),
                "tolerance_mode": tol_mode,
                "requested_sync_tol_mm": req_tol,
                "tolerance_tier": tier,
                "recommended_band": rec_band,
                "max_sync_err_mm": None,
                "strict_passed": False,
            }
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": json.dumps(err_payload, ensure_ascii=False)}],
                    "isError": True,
                },
            }

    return _rpc_error(req_id, -32601, f"Method not found: {method}")


class _CegitsuHttpHandler(BaseHTTPRequestHandler):
    """HTTP JSON-RPC 2.0 `/mcp` + `cegis-viewer-mesh-v1` bridge handler (for p3cad & HTTP MCP clients)."""

    def log_message(self, fmt: str, *args: Any) -> None:
        return

    def _send_json(self, status: int, payload: Dict[str, Any]) -> None:
        body = json.dumps(payload, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        path = self.path.split("?", 1)[0]
        if path in ("/health", "/api/health"):
            existing_bin = find_existing_binary()
            self._send_json(
                HTTPStatus.OK,
                {
                    "ok": True,
                    "server": MCP_SERVER_NAME,
                    "version": MCP_SERVER_VERSION,
                    "tools": len(TOOLS),
                    "mode": "local",
                    "binary_installed": existing_bin is not None,
                    "local_bin": str(existing_bin) if existing_bin is not None else None,
                },
            )
            return
        self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"Unknown GET endpoint: {path}"})

    def do_POST(self) -> None:
        path = self.path.split("?", 1)[0]
        length = int(self.headers.get("Content-Length", "0") or "0")
        raw = self.rfile.read(length) if length > 0 else b""

        if path == "/mcp":
            try:
                msg = json.loads(raw.decode("utf-8"), parse_constant=_reject_constant)
            except Exception as exc:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": f"Parse error: {exc}"}},
                )
                return
            resp = handle_rpc(msg)
            if resp is None:
                self.send_response(HTTPStatus.ACCEPTED)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            self._send_json(HTTPStatus.OK, resp)
            return

        if path == "/api/export-viewer-mesh":
            try:
                body = json.loads(raw.decode("utf-8")) if raw else {}
                step_path = resolve_local_path(str(body["step_path"]))
                from cegitsu.mesh_adapter import CegitsuCliMeshBackend as CegisCliMeshBackend, validate_and_normalize_mesh

                backend = CegisCliMeshBackend(runner=RUNNER)
                mesh_raw = json.loads(backend.export_mesh_json_bytes(step_path).decode("utf-8"))
                mesh = validate_and_normalize_mesh(mesh_raw)
                audit = backend.audit_step(step_path)
                self._send_json(HTTPStatus.OK, {"ok": True, "mesh": mesh, "audit": audit})
            except Exception as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)})
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"Unknown POST endpoint: {path}"})


def serve_http(host: str, port: int) -> int:
    class _ReusableThreadingHTTPServer(ThreadingHTTPServer):
        daemon_threads = True
        allow_reuse_address = True

    srv = _ReusableThreadingHTTPServer((host, port), _CegitsuHttpHandler)
    bound_host, bound_port = srv.server_address[0], int(srv.server_address[1])
    origin = f"http://{bound_host}:{bound_port}"
    ready_line = {
        "ready": True,
        "server": MCP_SERVER_NAME,
        "host": bound_host,
        "port": bound_port,
        "origin": origin,
        "mcpUrl": f"{origin}/mcp",
    }
    sys.stdout.write(json.dumps(ready_line, ensure_ascii=False) + "\n")
    sys.stdout.flush()
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()
    return 0


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description="Cegitsu MCP server (stdio default, or --http)")
    ap.add_argument("--http", action="store_true", help="Serve JSON-RPC 2.0 MCP over HTTP POST /mcp")
    ap.add_argument("--stdio", action="store_true", help="Serve JSON-RPC 2.0 MCP over stdio (default)")
    ap.add_argument("--host", default=os.environ.get("CEGITSU_MCP_HOST", "127.0.0.1"))
    ap.add_argument("--port", type=int, default=int(os.environ.get("CEGITSU_MCP_PORT", "8983")))
    parsed = ap.parse_args(argv)

    if parsed.http and not parsed.stdio:
        return serve_http(parsed.host, parsed.port)

    stdin_buf = sys.stdin.buffer
    stdout_buf = sys.stdout.buffer
    while True:
        try:
            payload, framing = _read_frame(stdin_buf)
        except Exception as exc:
            sys.stderr.write(f"MCP framing error: {exc}\n")
            return 1
        if payload is None:
            return 0
        try:
            msg = json.loads(payload.decode("utf-8"), parse_constant=_reject_constant)
        except (ValueError, RecursionError):
            _write_message(stdout_buf, _rpc_error(None, -32700, "Parse error"), framing)
            continue
        resp = handle_rpc(msg)
        if resp is not None:
            _write_message(stdout_buf, resp, framing)


if __name__ == "__main__":
    raise SystemExit(main())
