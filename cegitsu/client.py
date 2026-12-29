#!/usr/bin/env python3
"""Zero-dependency Python SDK for Cegitsu (`worker-stdio`, `run-recipe`, and `run-feature-dag`).

Uses ONLY the Python 3.9+ standard library and executes locally via the
precompiled Cegitsu native binary (auto-downloaded and SHA-256 verified on first use).
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import math
import os
import shutil
import subprocess
import sys
import tempfile
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple, Union

from cegitsu.binary_manager import ensure_cegitsu_binary

MAX_VERTEX_TOL_MM = 1.0e-6
DEFAULT_SYNC_TOL_MM = 1.0e-5
RECOMMENDED_MAX_SYNC_TOL_MM = 1.0e-4
MAX_SYNC_TOL_CAP_MM = 1.0e-2


def get_runs_dir(runs_dir: Optional[Union[str, Path]] = None) -> Path:
    if runs_dir is not None:
        return Path(runs_dir).expanduser().resolve()
    override = os.environ.get("CEGITSU_RUNS_DIR", "").strip()
    if override:
        return Path(override).expanduser().resolve()
    return (Path.home() / ".cegitsu" / "runs").resolve()


def resolve_local_path(
    raw_path: Union[str, Path],
    base_dir: Optional[Path] = None,
) -> Path:
    p = Path(raw_path).expanduser()
    if p.is_absolute():
        return p.resolve()
    if base_dir is not None and (base_dir / p).exists():
        return (base_dir / p).resolve()
    if p.exists():
        return p.resolve()
    anchor = base_dir if base_dir is not None else Path.cwd()
    return (anchor / p).resolve()


def _extract_last_json(text: str) -> Optional[Dict[str, Any]]:
    for ln in reversed(text.splitlines()):
        s = ln.strip()
        if s.startswith("{") and s.endswith("}"):
            try:
                parsed = json.loads(s)
                if isinstance(parsed, dict):
                    return parsed
            except json.JSONDecodeError:
                continue
    return None


class CegisWorkerError(RuntimeError):
    """Raised when a worker-stdio command returns ok=False or fails transport."""

    def __init__(self, message: str, response: Optional[Dict[str, Any]] = None) -> None:
        super().__init__(message)
        self.response: Dict[str, Any] = response or {}


class CegisRecipeError(RuntimeError):
    """Raised when `run_recipe` fails execution or ExactOracle commit gating."""

    def __init__(self, message: str, report: Optional[Dict[str, Any]] = None) -> None:
        super().__init__(message)
        self.report: Dict[str, Any] = report or {}


CegitsuWorkerError = CegisWorkerError
CegitsuRecipeError = CegisRecipeError


def resolve_execution_mode(
    mode: str = "local",
    local_bin: Optional[Union[str, Path]] = None,
) -> Tuple[str, Path]:
    if local_bin is not None:
        bp = Path(local_bin).expanduser().resolve()
        if not bp.is_file():
            raise FileNotFoundError(f"Cegitsu binary not found at: {bp}")
        return "local", bp
    return "local", ensure_cegitsu_binary(auto_download=True)


class CegisWorker:
    """Persistent in-memory B-Rep handle session over `cegitsu worker-stdio` (NDJSON)."""

    def __init__(
        self,
        *,
        mode: str = "local",
        local_bin: Optional[Union[str, Path]] = None,
        tolerance_mode: str = "standard",
        sync_tol_mm: Optional[float] = None,
        raise_on_error: bool = True,
        **_unused: Any,
    ) -> None:
        resolved_mode, bin_path = resolve_execution_mode(mode=mode, local_bin=local_bin)
        self.mode: str = resolved_mode
        self.local_bin: Path = bin_path
        self.tolerance_mode: str = (tolerance_mode or "standard").strip().lower()
        self.sync_tol_mm: float = (
            float(sync_tol_mm)
            if sync_tol_mm is not None
            else (1.0e-6 if self.tolerance_mode == "strict" else (1.0e-3 if self.tolerance_mode == "tolerant" else DEFAULT_SYNC_TOL_MM))
        )
        self.raise_on_error: bool = raise_on_error

        self._proc: Optional[subprocess.Popen[str]] = None
        self._next_id: int = 1
        self._closed: bool = False

    def __enter__(self) -> "CegisWorker":
        self.start()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    @property
    def is_running(self) -> bool:
        return self._proc is not None and self._proc.poll() is None

    def start(self) -> "CegisWorker":
        if self.is_running:
            return self
        self._closed = False
        tol_args = ["--tolerance-mode", self.tolerance_mode, "--sync-tol-mm", f"{self.sync_tol_mm:.17g}"]
        self._proc = subprocess.Popen(
            [str(self.local_bin), "worker-stdio", *tol_args],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            bufsize=1,
        )
        return self

    def _stage_upload(self, local_path: Path) -> str:
        if not local_path.is_file():
            raise FileNotFoundError(f"Input STEP file not found: {local_path}")
        return str(local_path)

    def _allocate_remote_out(self, local_path: Path) -> str:
        local_path.parent.mkdir(parents=True, exist_ok=True)
        return str(local_path)

    def _pull_remote_out(self, remote_path: str, local_path: Path) -> None:
        return

    def request(
        self,
        cmd: str,
        params: Optional[Dict[str, Any]] = None,
        *,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        if not self.is_running:
            self.start()
        assert self._proc is not None and self._proc.stdin is not None and self._proc.stdout is not None

        req_id = self._next_id
        self._next_id += 1
        payload: Dict[str, Any] = {"id": req_id, "cmd": cmd}
        if params:
            for k, v in params.items():
                if v is not None and k not in ("id", "cmd"):
                    payload[k] = v

        wire = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        try:
            self._proc.stdin.write(wire + "\n")
            self._proc.stdin.flush()
        except BrokenPipeError as exc:
            stderr_txt = self._proc.stderr.read() if self._proc.stderr else ""
            raise CegisWorkerError(f"Worker stdin broken pipe: {stderr_txt}") from exc

        while True:
            line = self._proc.stdout.readline()
            if not line:
                stderr_txt = self._proc.stderr.read() if self._proc.stderr else ""
                rc = self._proc.poll()
                raise CegisWorkerError(
                    f"Unexpected EOF from worker-stdio (rc={rc}): {stderr_txt.strip()}"
                )
            stripped = line.strip()
            if not stripped:
                continue
            try:
                resp = json.loads(stripped)
            except json.JSONDecodeError as exc:
                raise CegisWorkerError(
                    f"Malformed non-JSON line on worker stdout: {stripped!r}"
                ) from exc
            if not isinstance(resp, dict):
                raise CegisWorkerError(f"Worker response must be a JSON object, got: {resp!r}")
            break

        should_check = self.raise_on_error if check is None else check
        if should_check and not resp.get("ok", False):
            err_msg = resp.get("error") or resp.get("status") or f"Command '{cmd}' failed"
            raise CegisWorkerError(f"cegis_brep worker-stdio '{cmd}' failed: {err_msg}", response=resp)
        return resp

    # ------------------------------------------------------------------
    # High-level in-memory handle operations
    # ------------------------------------------------------------------

    def ping(self, *, check: Optional[bool] = None) -> Dict[str, Any]:
        return self.request("ping", check=check)

    def stats(self, *, check: Optional[bool] = None) -> Dict[str, Any]:
        return self.request("stats", check=check)

    def list_handles(self, *, check: Optional[bool] = None) -> Dict[str, Any]:
        return self.request("list_handles", check=check)

    def drop(
        self,
        handle: Union[str, Sequence[str]],
        *,
        ignore_missing: bool = False,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        if isinstance(handle, str):
            return self.request("drop", {"handle": handle, "ignore_missing": ignore_missing}, check=check)
        return self.request(
            "drop",
            {"handles": [str(h) for h in handle], "ignore_missing": ignore_missing},
            check=check,
        )

    def clear(self, *, check: Optional[bool] = None) -> Dict[str, Any]:
        return self.request("clear", check=check)

    def clone(
        self,
        handle: str,
        *,
        out: Optional[str] = None,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        return self.request("clone", {"handle": handle, "out": out}, check=check)

    def load_step(
        self,
        path: Union[str, Path],
        *,
        handle: Optional[str] = None,
        heal_ssi: bool = True,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        local_path = resolve_local_path(path)
        staged_in = self._stage_upload(local_path)
        resp = self.request(
            "load_step",
            {"path": staged_in, "out": handle, "heal_ssi": heal_ssi},
            check=check,
        )
        resp["path"] = str(local_path)
        return resp

    def save_step(
        self,
        handle: str,
        path: Union[str, Path],
        *,
        name: Optional[str] = None,
        part_id: Optional[str] = None,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        local_out = resolve_local_path(path)
        remote_out = self._allocate_remote_out(local_out)
        resp = self.request(
            "save_step",
            {
                "handle": handle,
                "path": remote_out,
                "name": name,
                "part_id": part_id,
            },
            check=False,
        )
        if resp.get("ok"):
            self._pull_remote_out(remote_out, local_out)
            resp["path"] = str(local_out)
            resp["out_bytes"] = local_out.stat().st_size
        should_check = self.raise_on_error if check is None else check
        if should_check and not resp.get("ok", False):
            raise CegisWorkerError(
                f"save_step failed: {resp.get('error', 'ExactOracle rejected export')}",
                response=resp,
            )
        return resp

    def inspect(
        self, handle: str, *,
        bbox: Optional[Sequence[float]] = None,
        surface_kinds: Optional[Union[str, Sequence[str]]] = None,
        min_area_mm2: Optional[float] = None,
        max_area_mm2: Optional[float] = None,
        face_ids: Optional[Sequence[int]] = None,
        max_faces: Optional[int] = None,
        include_edges: Optional[bool] = None,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        params = {
            "handle": handle, "bbox": bbox, "surface_kinds": surface_kinds,
            "min_area_mm2": min_area_mm2, "max_area_mm2": max_area_mm2,
            "face_ids": face_ids, "max_faces": max_faces, "include_edges": include_edges,
        }
        return self.request("inspect", params, check=check)

    def ray_probe(
        self,
        handle: str,
        origin: Sequence[float],
        direction: Sequence[float],
        *,
        both_ways: bool = False,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        return self.request(
            "ray_probe",
            {
                "handle": handle,
                "origin": [float(origin[0]), float(origin[1]), float(origin[2])],
                "direction": [float(direction[0]), float(direction[1]), float(direction[2])],
                "both_ways": bool(both_ways),
            },
            check=check,
        )

    def slice_svg(
        self,
        handle: str,
        *,
        axis: str = "X",
        coord_mm: Optional[float] = None,
        coords_mm: Optional[Sequence[float]] = None,
        svg_out_path: Optional[Union[str, Path]] = None,
        path: Optional[Union[str, Path]] = None,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        if path is not None and svg_out_path is not None:
            raise ValueError("Specify only one of path and svg_out_path")
        path = path if path is not None else svg_out_path
        if (coord_mm is None) == (coords_mm is None):
            raise ValueError("Specify exactly one of coord_mm or coords_mm")
        params: Dict[str, Any] = {"handle": handle, "axis": axis, "coord_mm": coord_mm, "coords_mm": coords_mm}
        local_out: Optional[Path] = None
        remote_out: Optional[str] = None
        if path is not None:
            local_out = resolve_local_path(path)
            remote_out = self._allocate_remote_out(local_out)
            params["path"] = remote_out
        resp = self.request("slice_svg", params, check=False)
        if resp.get("ok") and local_out is not None and remote_out is not None:
            self._pull_remote_out(remote_out, local_out)
            target = resp["sections"][0] if "sections" in resp else resp
            target["svg_path"] = str(local_out)
        should_check = self.raise_on_error if check is None else check
        if should_check and not resp.get("ok", False):
            raise CegisWorkerError(f"slice_svg failed: {resp.get('error', 'unknown')}", response=resp)
        return resp

    def danger_band(
        self,
        a: str,
        b: str,
        *,
        min_gap_mm: float = 1e-6,
        max_gap_mm: float = 0.15,
        snap_out_handle: Optional[str] = None,
        snap_out_path: Optional[Union[str, Path]] = None,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        local_snap: Optional[Path] = None
        remote_snap: Optional[str] = None
        if snap_out_path is not None:
            local_snap = resolve_local_path(snap_out_path)
            remote_snap = self._allocate_remote_out(local_snap)
        resp = self.request(
            "danger_band",
            {
                "a": a,
                "b": b,
                "min_gap_mm": float(min_gap_mm),
                "max_gap_mm": float(max_gap_mm),
                "snap_out_handle": snap_out_handle,
                "snap_out_path": remote_snap,
            },
            check=False,
        )
        if resp.get("ok") and local_snap is not None and remote_snap is not None:
            self._pull_remote_out(remote_snap, local_snap)
            resp["snap_out_path"] = str(local_snap)
        should_check = self.raise_on_error if check is None else check
        if should_check and not resp.get("ok", False):
            raise CegisWorkerError(f"danger_band failed: {resp.get('error', 'unknown')}", response=resp)
        return resp

    def boolean(
        self,
        a: str,
        b: str,
        op: str = "difference",
        *,
        out: Optional[str] = None,
        snap_flush: bool = False,
        allow_danger_band: bool = False,
        min_gap_mm: float = 1e-6,
        max_gap_mm: float = 0.15,
        use_broadphase: bool = True,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        return self.request(
            "boolean",
            {
                "a": a,
                "b": b,
                "op": op,
                "out": out,
                "snap_flush": bool(snap_flush),
                "allow_danger_band": bool(allow_danger_band),
                "min_gap_mm": float(min_gap_mm),
                "max_gap_mm": float(max_gap_mm),
                "use_broadphase": bool(use_broadphase),
            },
            check=check,
        )

    def constrained_boolean(
        self,
        handle: str,
        *,
        op: str = "difference",
        shape: str = "cylinder",
        on_face: str = "top",
        up_to_face: Optional[str] = None,
        through_all: bool = False,
        depth_mm: float = 5.0,
        embed_mm: float = 0.0,
        flush_with: Optional[Union[str, Sequence[str]]] = None,
        width_mm: float = 4.0,
        length_mm: float = 4.0,
        radius_mm: float = 2.0,
        offset_u_mm: float = 0.0,
        offset_v_mm: float = 0.0,
        use_broadphase: bool = True,
        out: Optional[str] = None,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        fw_val: Any = None
        if isinstance(flush_with, str):
            fw_val = flush_with
        elif flush_with is not None:
            fw_val = [str(x) for x in flush_with]
        return self.request(
            "constrained_boolean",
            {
                "in": handle,
                "out": out,
                "op": op,
                "shape": shape,
                "on_face": on_face,
                "up_to_face": up_to_face,
                "through_all": bool(through_all),
                "depth_mm": float(depth_mm),
                "embed_mm": float(embed_mm),
                "flush_with": fw_val,
                "width_mm": float(width_mm),
                "length_mm": float(length_mm),
                "radius_mm": float(radius_mm),
                "offset_u_mm": float(offset_u_mm),
                "offset_v_mm": float(offset_v_mm),
                "use_broadphase": bool(use_broadphase),
            },
            check=check,
        )

    def fillet(
        self,
        handle: str,
        *,
        radius_mm: float = 0.5,
        edges: Union[str, Sequence[int]] = "auto-outer-rim",
        out: Optional[str] = None,
        use_broadphase: bool = True,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        edges_val: Any = edges if isinstance(edges, str) else [int(e) for e in edges]
        return self.request(
            "fillet",
            {
                "in": handle,
                "out": out,
                "radius_mm": float(radius_mm),
                "edges": edges_val,
                "use_broadphase": bool(use_broadphase),
            },
            check=check,
        )

    def shell(
        self,
        handle: str,
        thickness_mm: float,
        *,
        open_faces: Union[str, Sequence[Union[str, int]]] = "bottom",
        out: Optional[str] = None,
        use_broadphase: bool = True,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        of_val: Any = open_faces if isinstance(open_faces, str) else list(open_faces)
        return self.request(
            "shell",
            {
                "in": handle,
                "out": out,
                "thickness_mm": float(thickness_mm),
                "open_faces": of_val,
                "use_broadphase": bool(use_broadphase),
            },
            check=check,
        )

    def export_viewer_mesh(
        self,
        handle: str,
        path: Union[str, Path],
        *,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        local_out = resolve_local_path(path)
        remote_out = self._allocate_remote_out(local_out)
        resp = self.request(
            "export_viewer_mesh",
            {"handle": handle, "path": remote_out},
            check=False,
        )
        if resp.get("ok"):
            self._pull_remote_out(remote_out, local_out)
            resp["out"] = str(local_out)
        should_check = self.raise_on_error if check is None else check
        if should_check and not resp.get("ok", False):
            raise CegisWorkerError(
                f"export_viewer_mesh failed: {resp.get('error', 'unknown')}",
                response=resp,
            )
        return resp

    def extrude(
        self,
        profile: Union[Dict[str, Any], str, Path],
        *,
        distance_mm: float = 10.0,
        symmetric: bool = False,
        direction: Optional[Sequence[float]] = None,
        offset_2d_mm: float = 0.0,
        offset_join: str = "round",
        out: Optional[str] = None,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        params: Dict[str, Any] = {
            "distance_mm": float(distance_mm),
            "symmetric": bool(symmetric),
            "offset_2d_mm": float(offset_2d_mm),
            "offset_join": str(offset_join),
            "out": out,
        }
        if direction is not None:
            params["direction"] = [float(direction[0]), float(direction[1]), float(direction[2])]
        if isinstance(profile, dict):
            params["profile"] = profile
        elif isinstance(profile, str) and profile.strip().startswith("{"):
            params["profile_json"] = profile.strip()
        else:
            local_prof = resolve_local_path(profile)
            params["profile_path"] = self._stage_upload(local_prof)
        return self.request("extrude", params, check=check)

    def transform(
        self,
        handle: str,
        *,
        translate: Optional[Sequence[float]] = None,
        rotate_deg: Optional[float] = None,
        rotate_rad: Optional[float] = None,
        axis: Optional[Sequence[float]] = None,
        axis_origin: Optional[Sequence[float]] = None,
        matrix: Optional[Sequence[Any]] = None,
        out: Optional[str] = None,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        params: Dict[str, Any] = {"in": handle, "out": out}
        if translate is not None:
            params["translate"] = [float(translate[0]), float(translate[1]), float(translate[2])]
        if rotate_rad is not None:
            params["rotate_rad"] = float(rotate_rad)
        elif rotate_deg is not None:
            params["rotate_deg"] = float(rotate_deg)
        if axis is not None:
            params["axis"] = [float(axis[0]), float(axis[1]), float(axis[2])]
        if axis_origin is not None:
            params["axis_origin"] = [float(axis_origin[0]), float(axis_origin[1]), float(axis_origin[2])]
        if matrix is not None:
            params["matrix"] = list(matrix)
        return self.request("transform", params, check=check)

    def mirror(
        self,
        handle: str,
        *,
        plane: Optional[str] = None,
        plane_origin: Sequence[float] = (0.0, 0.0, 0.0),
        plane_normal: Optional[Sequence[float]] = None,
        out: Optional[str] = None,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        params: Dict[str, Any] = {
            "in": handle,
            "plane": plane,
            "plane_origin": [float(plane_origin[0]), float(plane_origin[1]), float(plane_origin[2])],
            "out": out,
        }
        if plane_normal is not None:
            params["plane_normal"] = [
                float(plane_normal[0]),
                float(plane_normal[1]),
                float(plane_normal[2]),
            ]
        return self.request("mirror", params, check=check)

    def scale(
        self,
        handle: str,
        scale: Union[float, Sequence[float]],
        *,
        center: Sequence[float] = (0.0, 0.0, 0.0),
        out: Optional[str] = None,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        s_val: Any = (
            float(scale)
            if isinstance(scale, (int, float))
            else [float(scale[0]), float(scale[1]), float(scale[2])]
        )
        return self.request(
            "scale",
            {
                "in": handle,
                "scale": s_val,
                "center": [float(center[0]), float(center[1]), float(center[2])],
                "out": out,
            },
            check=check,
        )

    def chamfer(
        self,
        handle: str,
        *,
        distance1_mm: float = 0.5,
        distance2_mm: Optional[float] = None,
        edges: Union[str, Sequence[int]] = "auto-outer-rim",
        ref_face_id: Optional[int] = None,
        out: Optional[str] = None,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        edges_val: Any = edges if isinstance(edges, str) else [int(e) for e in edges]
        params: Dict[str, Any] = {
            "in": handle,
            "out": out,
            "distance1_mm": float(distance1_mm),
            "edges": edges_val,
        }
        if distance2_mm is not None:
            params["distance2_mm"] = float(distance2_mm)
        if ref_face_id is not None:
            params["ref_face_id"] = int(ref_face_id)
        return self.request("chamfer", params, check=check)

    def mass_props(
        self,
        handle: str,
        *,
        density_g_cm3: float = 0.0,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        return self.request(
            "mass_props",
            {"handle": handle, "density_g_cm3": float(density_g_cm3)},
            check=check,
        )

    def audit_assembly(
        self,
        parts: Optional[Sequence[Union[str, Dict[str, Any]]]] = None,
        *,
        min_gap_mm: float = 1e-6,
        max_gap_mm: float = 0.15,
        include_clear: Optional[bool] = None,
        query_pairs: Optional[Sequence[Union[Sequence[str], Dict[str, str]]]] = None,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        staged_parts: Optional[List[Any]] = None
        if parts is not None:
            staged_parts = []
            for item in parts:
                if isinstance(item, str):
                    staged_parts.append(item)
                elif isinstance(item, dict):
                    cp = dict(item)
                    if not cp.get("handle") and not cp.get("in"):
                        pk = _first_present_key(cp, ("path", "step_path"))
                        if pk:
                            lp = resolve_local_path(cp[pk])
                            cp["path"] = self._stage_upload(lp)
                            if not cp.get("part_id") and not cp.get("id") and not cp.get("name"):
                                cp["part_id"] = lp.stem
                    staged_parts.append(cp)
                else:
                    raise TypeError(f"Unsupported assembly part item: {item!r}")
        return self.request(
            "audit_assembly",
            {
                "parts": staged_parts,
                "include_clear": include_clear,
                "query_pairs": query_pairs,
                "min_gap_mm": float(min_gap_mm),
                "max_gap_mm": float(max_gap_mm),
            },
            check=check,
        )

    def export_stl(
        self,
        handle: str,
        path: Union[str, Path],
        *,
        part_id: Optional[str] = None,
        chord_tol_mm: float = 0.025,
        max_edge_subdiv: int = 40,
        max_face_grid: int = 18,
        header_text: Optional[str] = None,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        local_out = resolve_local_path(path)
        remote_out = self._allocate_remote_out(local_out)
        resp = self.request(
            "export_stl",
            {
                "handle": handle,
                "path": remote_out,
                "part_id": part_id,
                "chord_tol_mm": float(chord_tol_mm),
                "max_edge_subdiv": int(max_edge_subdiv),
                "max_face_grid": int(max_face_grid),
                "header_text": header_text,
            },
            check=False,
        )
        if resp.get("ok"):
            self._pull_remote_out(remote_out, local_out)
            resp["path"] = str(local_out)
            resp["out_bytes"] = local_out.stat().st_size
        should_check = self.raise_on_error if check is None else check
        if should_check and not resp.get("ok", False):
            raise CegisWorkerError(
                f"export_stl failed: {resp.get('error', 'Watertight STL certification failed')}",
                response=resp,
            )
        return resp

    def extract_sheet(
        self,
        handle: str,
        *,
        faces: Union[str, int, Sequence[Union[str, int]]] = "top",
        normal: Optional[Sequence[float]] = None,
        max_angle_deg: float = 45.0,
        out: Optional[str] = None,
        out_path: Optional[Union[str, Path]] = None,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        faces_val: Any
        if isinstance(faces, (str, int)):
            faces_val = faces
        else:
            faces_val = list(faces)

        local_out: Optional[Path] = None
        remote_out: Optional[str] = None
        if out_path is not None:
            local_out = resolve_local_path(out_path)
            remote_out = self._allocate_remote_out(local_out)

        params: Dict[str, Any] = {
            "in": handle,
            "out": out,
            "faces": faces_val,
            "max_angle_deg": float(max_angle_deg),
            "out_path": remote_out,
        }
        if normal is not None:
            params["normal"] = [float(normal[0]), float(normal[1]), float(normal[2])]

        resp = self.request("extract_sheet", params, check=False)
        if resp.get("ok") and local_out is not None and remote_out is not None:
            self._pull_remote_out(remote_out, local_out)
            resp["out_path"] = str(local_out)
        should_check = self.raise_on_error if check is None else check
        if should_check and not resp.get("ok", False):
            raise CegisWorkerError(
                f"extract_sheet failed: {resp.get('error', 'SheetAudit rejected extract_sheet')}",
                response=resp,
            )
        return resp

    def offset_sheet(
        self,
        handle: str,
        distance_mm: float,
        *,
        grid_n: int = 33,
        out: Optional[str] = None,
        out_path: Optional[Union[str, Path]] = None,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        local_out: Optional[Path] = None
        remote_out: Optional[str] = None
        if out_path is not None:
            local_out = resolve_local_path(out_path)
            remote_out = self._allocate_remote_out(local_out)

        resp = self.request(
            "offset_sheet",
            {
                "in": handle,
                "out": out,
                "distance_mm": float(distance_mm),
                "grid_n": int(grid_n),
                "out_path": remote_out,
            },
            check=False,
        )
        if resp.get("ok") and local_out is not None and remote_out is not None:
            self._pull_remote_out(remote_out, local_out)
            resp["out_path"] = str(local_out)
        should_check = self.raise_on_error if check is None else check
        if should_check and not resp.get("ok", False):
            raise CegisWorkerError(
                f"offset_sheet failed: {resp.get('error', 'SheetAudit rejected offset_sheet')}",
                response=resp,
            )
        return resp

    def thicken_sheet(
        self,
        handle: str,
        thickness_mm: float,
        *,
        symmetric: bool = False,
        grid_n: int = 33,
        out: Optional[str] = None,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        return self.request(
            "thicken_sheet",
            {
                "in": handle,
                "out": out,
                "thickness_mm": float(thickness_mm),
                "symmetric": bool(symmetric),
                "grid_n": int(grid_n),
            },
            check=check,
        )

    thicken = thicken_sheet

    def split_body(
        self,
        handle: str,
        *,
        plane: Optional[str] = None,
        plane_origin: Optional[Sequence[float]] = None,
        plane_normal: Optional[Sequence[float]] = None,
        coord_mm: Optional[float] = None,
        cutter: Optional[str] = None,
        cutter_path: Optional[Union[str, Path]] = None,
        keep: str = "both",
        out: Optional[str] = None,
        out_pos: Optional[str] = None,
        out_neg: Optional[str] = None,
        out_pos_path: Optional[Union[str, Path]] = None,
        out_neg_path: Optional[Union[str, Path]] = None,
        use_broadphase: bool = True,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        params: Dict[str, Any] = {
            "in": handle,
            "keep": str(keep),
            "out": out,
            "out_pos": out_pos,
            "out_neg": out_neg,
            "use_broadphase": bool(use_broadphase),
        }
        if plane is not None:
            params["plane"] = str(plane)
        if plane_origin is not None:
            params["plane_origin"] = [float(plane_origin[0]), float(plane_origin[1]), float(plane_origin[2])]
        if plane_normal is not None:
            params["plane_normal"] = [float(plane_normal[0]), float(plane_normal[1]), float(plane_normal[2])]
        if coord_mm is not None:
            params["coord_mm"] = float(coord_mm)
        if cutter is not None:
            params["cutter"] = str(cutter)
        if cutter_path is not None:
            params["cutter_path"] = self._stage_upload(resolve_local_path(cutter_path))

        local_pos: Optional[Path] = None
        remote_pos: Optional[str] = None
        if out_pos_path is not None:
            local_pos = resolve_local_path(out_pos_path)
            remote_pos = self._allocate_remote_out(local_pos)
            params["out_pos_path"] = remote_pos

        local_neg: Optional[Path] = None
        remote_neg: Optional[str] = None
        if out_neg_path is not None:
            local_neg = resolve_local_path(out_neg_path)
            remote_neg = self._allocate_remote_out(local_neg)
            params["out_neg_path"] = remote_neg

        resp = self.request("split_body", params, check=False)
        if resp.get("ok"):
            if local_pos is not None and remote_pos is not None and resp.get("has_positive"):
                self._pull_remote_out(remote_pos, local_pos)
                resp["out_pos_path"] = str(local_pos)
            if local_neg is not None and remote_neg is not None and resp.get("has_negative"):
                self._pull_remote_out(remote_neg, local_neg)
                resp["out_neg_path"] = str(local_neg)
        should_check = self.raise_on_error if check is None else check
        if should_check and not resp.get("ok", False):
            raise CegisWorkerError(
                f"split_body failed: {resp.get('error', 'ExactOracle rejected split_body')}",
                response=resp,
            )
        return resp

    def tube(
        self, points: Optional[Sequence[Sequence[float]]] = None, *,
        radius_mm: Optional[float] = None, inner_radius_mm: float = 0,
        bend_radius_mm: float = 0, corner_radii_mm: Optional[Sequence[Optional[float]]] = None,
        closed: bool = False, check_self_intersection: bool = True,
        helix: Optional[Dict[str, Any]] = None, feature_tag: Optional[str] = None,
        spec: Optional[Union[Dict[str, Any], str]] = None, spec_path: Optional[Union[str, Path]] = None,
        out: Optional[str] = None, check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        params: Dict[str, Any] = {"out": out, "feature_tag": feature_tag}
        if spec_path is not None:
            params["spec_path"] = self._stage_upload(resolve_local_path(spec_path))
        elif spec is not None:
            params["spec"] = spec
        else:
            params.update(points=points, helix=helix, radius_mm=radius_mm,
                          inner_radius_mm=inner_radius_mm, bend_radius_mm=bend_radius_mm,
                          corner_radii_mm=corner_radii_mm, closed=closed,
                          check_self_intersection=check_self_intersection)
        return self.request("tube", params, check=check)

    def loft(
        self,
        sections: Optional[Sequence[Any]] = None,
        *,
        guide_rails: Optional[Sequence[Any]] = None,
        solid: bool = True,
        ruled: bool = False,
        spec: Optional[Union[Dict[str, Any], str]] = None,
        spec_path: Optional[Union[str, Path]] = None,
        out: Optional[str] = None,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        params: Dict[str, Any] = {
            "out": out,
            "solid": bool(solid),
            "ruled": bool(ruled),
        }
        if spec is not None:
            params["spec"] = spec
        elif spec_path is not None:
            params["spec_path"] = self._stage_upload(resolve_local_path(spec_path))
        elif sections is not None:
            params["sections"] = list(sections)
            if guide_rails is not None:
                params["guide_rails"] = list(guide_rails)
        else:
            raise ValueError("loft requires 'sections', 'spec', or 'spec_path'")
        return self.request("loft", params, check=check)

    def patch(
        self,
        curves: Optional[Sequence[Any]] = None,
        *,
        points_3d: Optional[Sequence[Sequence[float]]] = None,
        force_nurbs: bool = False,
        plate_grid_n: int = 23,
        thicken_mm: Optional[float] = None,
        symmetric: bool = False,
        spec: Optional[Union[Dict[str, Any], str]] = None,
        spec_path: Optional[Union[str, Path]] = None,
        out: Optional[str] = None,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        params: Dict[str, Any] = {
            "out": out,
            "force_nurbs": bool(force_nurbs),
            "plate_grid_n": int(plate_grid_n),
            "symmetric": bool(symmetric),
        }
        if thicken_mm is not None:
            params["thicken_mm"] = float(thicken_mm)
        if spec is not None:
            params["spec"] = spec
        elif spec_path is not None:
            params["spec_path"] = self._stage_upload(resolve_local_path(spec_path))
        elif curves is not None:
            params["curves"] = list(curves)
        elif points_3d is not None:
            params["points_3d"] = [[float(p[0]), float(p[1]), float(p[2])] for p in points_3d]
        else:
            raise ValueError("patch requires 'curves', 'points_3d', 'spec', or 'spec_path'")
        return self.request("patch", params, check=check)

    def tag_entities(
        self,
        handle: str,
        rules: Union[Dict[str, Any], Sequence[Dict[str, Any]]],
        *,
        out: Optional[str] = None,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        rules_payload = list(rules) if isinstance(rules, (list, tuple)) else [dict(rules)]
        return self.request(
            "tag_entities",
            {"in": handle, "rules": rules_payload, "out": out},
            check=check,
        )

    def select_entities(
        self,
        handle: str,
        select: Any = "all",
        *,
        target: str = "face",
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        return self.request(
            "select_entities",
            {"in": handle, "target": str(target), "select": select},
            check=check,
        )

    def cut_clearance_opening(
        self,
        from_body: str,
        target: Union[str, Path],
        *,
        clearance_mm: float = 0.25,
        sweep_axis: Any = "auto",
        profile_shape: str = "silhouette",
        offset_join: str = "round",
        back_margin_mm: float = 1.0,
        front_overcut_mm: float = 2.0,
        depth_mm: Optional[float] = None,
        feature_tag: str = "clearance_opening",
        out: Optional[str] = None,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        params: Dict[str, Any] = {
            "from_body": from_body,
            "clearance_mm": float(clearance_mm),
            "sweep_axis": sweep_axis,
            "profile_shape": str(profile_shape),
            "offset_join": str(offset_join),
            "back_margin_mm": float(back_margin_mm),
            "front_overcut_mm": float(front_overcut_mm),
            "feature_tag": str(feature_tag),
            "out": out,
        }
        if isinstance(target, Path) or (isinstance(target, str) and Path(target).is_file()):
            params["target_path"] = self._stage_upload(resolve_local_path(target))
        else:
            params["target"] = str(target)
        if depth_mm is not None:
            params["depth_mm"] = float(depth_mm)
        return self.request("cut_clearance_opening", params, check=check)

    def place_feature_avoiding(
        self,
        feature: str,
        keepouts: Union[str, Path, Sequence[Any]],
        *,
        min_clearance_mm: float = 0.5,
        slide_axis: Any = "X",
        max_slide_mm: float = 50.0,
        bidirectional: bool = True,
        attach_to: Optional[str] = None,
        feature_tag: str = "",
        out: Optional[str] = None,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        raw_list = [keepouts] if isinstance(keepouts, (str, Path, dict)) else list(keepouts)
        staged_keepouts: List[Any] = []
        for item in raw_list:
            if isinstance(item, Path) or (isinstance(item, str) and Path(item).is_file()):
                lp = resolve_local_path(item)
                staged_keepouts.append({"id": lp.stem, "path": self._stage_upload(lp)})
            elif isinstance(item, dict) and (item.get("path") or item.get("step_path")):
                lp = resolve_local_path(item.get("path") or item["step_path"])
                staged_keepouts.append(
                    {"id": str(item.get("id") or item.get("part_id") or lp.stem), "path": self._stage_upload(lp)}
                )
            else:
                staged_keepouts.append(item)
        return self.request(
            "place_feature_avoiding",
            {
                "feature": feature,
                "keepouts": staged_keepouts,
                "min_clearance_mm": float(min_clearance_mm),
                "slide_axis": slide_axis,
                "max_slide_mm": float(max_slide_mm),
                "bidirectional": bool(bidirectional),
                "attach_to": attach_to,
                "feature_tag": str(feature_tag),
                "out": out,
            },
            check=check,
        )

    def fillet_max_feasible(
        self,
        handle: str,
        *,
        select: Any = "auto-outer-rim",
        target_r_mm: float = 0.5,
        min_r_mm: float = 0.05,
        rel_tol: float = 0.03,
        max_trials: int = 8,
        feature_tag: str = "",
        out: Optional[str] = None,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        return self.request(
            "fillet_max_feasible",
            {
                "in": handle,
                "select": select,
                "target_r_mm": float(target_r_mm),
                "min_r_mm": float(min_r_mm),
                "rel_tol": float(rel_tol),
                "max_trials": int(max_trials),
                "feature_tag": str(feature_tag),
                "out": out,
            },
            check=check,
        )

    def diagnose_brep(
        self,
        handle: str,
        *,
        targets: Optional[Sequence[Any]] = None,
        min_wall_mm: float = 0.8,
        min_clearance_mm: float = 0.25,
        probe_fillet_max_r_mm: float = 0.0,
        fillet_select: Any = None,
        wall_select: Any = None,
        check: Optional[bool] = None,
    ) -> Dict[str, Any]:
        params: Dict[str, Any] = {
            "in": handle,
            "min_wall_mm": float(min_wall_mm),
            "min_clearance_mm": float(min_clearance_mm),
            "probe_fillet_max_r_mm": float(probe_fillet_max_r_mm),
        }
        if targets:
            staged_t: List[Any] = []
            for item in targets:
                if isinstance(item, Path) or (isinstance(item, str) and Path(item).is_file()):
                    lp = resolve_local_path(item)
                    staged_t.append({"id": lp.stem, "path": self._stage_upload(lp)})
                elif isinstance(item, dict) and (item.get("path") or item.get("step_path")):
                    lp = resolve_local_path(item.get("path") or item["step_path"])
                    staged_t.append(
                        {"id": str(item.get("id") or item.get("part_id") or lp.stem), "path": self._stage_upload(lp)}
                    )
                else:
                    staged_t.append(item)
            params["targets"] = staged_t
        if fillet_select is not None:
            params["fillet_select"] = fillet_select
        if wall_select is not None:
            params["wall_select"] = wall_select
        return self.request("diagnose_brep", params, check=check)

    def quit(self) -> Dict[str, Any]:
        if not self.is_running:
            return {"ok": True, "cmd": "quit", "bye": True}
        try:
            return self.request("quit", check=False)
        finally:
            self.close()

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        proc = self._proc
        self._proc = None
        if proc is not None:
            if proc.poll() is None and proc.stdin is not None and proc.stdout is not None:
                try:
                    proc.stdin.write('{"id":0,"cmd":"quit"}\n')
                    proc.stdin.flush()
                    proc.stdout.readline()
                except Exception:
                    pass
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream is not None:
                    try:
                        stream.close()
                    except Exception:
                        pass
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


# ----------------------------------------------------------------------
# Batch Recipe Execution & ProjectRegistry Auto-Commit
# ----------------------------------------------------------------------

def _load_recipe_input(
    recipe: Union[Dict[str, Any], str, Path],
) -> Tuple[Dict[str, Any], Optional[Path], Optional[Path]]:
    """Return `(recipe_dict_copy, recipe_file_path_or_None, base_dir_or_None)`."""
    if isinstance(recipe, dict):
        return copy.deepcopy(recipe), None, None
    if isinstance(recipe, Path):
        rpath = resolve_local_path(recipe)
        doc = json.loads(rpath.read_text(encoding="utf-8"))
        if not isinstance(doc, dict):
            raise ValueError("Recipe JSON root must be an object")
        return doc, rpath, rpath.parent

    raw_s = str(recipe).strip()
    if raw_s.startswith("{"):
        doc = json.loads(raw_s)
        if not isinstance(doc, dict):
            raise ValueError("Recipe JSON root must be an object")
        return doc, None, None

    rpath = resolve_local_path(raw_s)
    doc = json.loads(rpath.read_text(encoding="utf-8"))
    if not isinstance(doc, dict):
        raise ValueError("Recipe JSON root must be an object")
    return doc, rpath, rpath.parent


def _step_cmd_name(step: Dict[str, Any]) -> str:
    for k in ("cmd", "op_name", "action", "method"):
        v = step.get(k)
        if isinstance(v, str) and v.strip():
            return v.strip().lower().replace("-", "_")
    op_v = step.get("op")
    if isinstance(op_v, str) and op_v.strip():
        low = op_v.strip().lower()
        if low not in {"union", "difference", "intersect", "intersection", "diff", "sub"}:
            return low.replace("-", "_")
    return ""


def _first_present_key(d: Dict[str, Any], keys: Sequence[str]) -> Optional[str]:
    for k in keys:
        v = d.get(k)
        if isinstance(v, str) and v.strip():
            return k
    return None


def _execute_recipe_cli(
    recipe_doc: Dict[str, Any],
    *,
    recipe_base_dir: Optional[Path],
    effective_out_dir: Path,
    mode: str,
    local_bin: Path,
    remote_host: str,
    remote_dir: str,
    tolerance_mode: str = "strict",
    sync_tol_mm: Optional[float] = None,
) -> Tuple[int, Dict[str, Any], str]:
    steps = recipe_doc.get("steps")
    if not isinstance(steps, list):
        raise ValueError("Recipe JSON must contain a 'steps' list")

    tol_flags: List[str] = ["--tolerance-mode", tolerance_mode]
    if sync_tol_mm is not None:
        tol_flags.extend(["--sync-tol-mm", f"{float(sync_tol_mm):.17g}"])

    effective_out_dir.mkdir(parents=True, exist_ok=True)
    staged_doc = copy.deepcopy(recipe_doc)

    if True:
        for step in staged_doc.get("steps", []):
            if not isinstance(step, dict):
                continue
            scmd = _step_cmd_name(step)
            if scmd == "load_step":
                in_k = _first_present_key(step, ("path", "in", "step_path", "in_step_path"))
                if in_k:
                    resolved_in = resolve_local_path(step[in_k], base_dir=recipe_base_dir)
                    step["path"] = str(resolved_in)
            elif scmd in ("extrude", "step_extrude"):
                if isinstance(step.get("profile_path"), str) and step["profile_path"].strip():
                    step["profile_path"] = str(resolve_local_path(step["profile_path"], base_dir=recipe_base_dir))
            elif scmd in ("split_body", "step_split_body"):
                ck = _first_present_key(step, ("cutter_path", "cutter_step_path", "sheet_path"))
                if ck:
                    step["cutter_path"] = str(resolve_local_path(step[ck], base_dir=recipe_base_dir))
            elif scmd in ("tube", "step_tube", "sweep_tube", "loft", "loft_sections", "step_loft"):
                sk = _first_present_key(step, ("spec_path", "loft_path"))
                if sk:
                    step["spec_path"] = str(resolve_local_path(step[sk], base_dir=recipe_base_dir))
            elif scmd in ("patch", "patch_boundary", "step_patch"):
                sk = _first_present_key(step, ("spec_path", "patch_path"))
                if sk:
                    step["spec_path"] = str(resolve_local_path(step[sk], base_dir=recipe_base_dir))
            elif scmd in ("audit_assembly", "step_audit_assembly"):
                if isinstance(step.get("parts"), list):
                    for p_item in step["parts"]:
                        if isinstance(p_item, dict) and not p_item.get("handle") and not p_item.get("in"):
                            pk = _first_present_key(p_item, ("path", "step_path"))
                            if pk:
                                lp = resolve_local_path(p_item[pk], base_dir=recipe_base_dir)
                                p_item["path"] = str(lp)
                                if not p_item.get("part_id") and not p_item.get("id") and not p_item.get("name"):
                                    p_item["part_id"] = lp.stem
            elif scmd in (
                "cut_clearance_opening",
                "place_feature_avoiding",
                "fillet_max_feasible",
                "diagnose",
                "diagnose_brep",
                "diagnose_step",
                "tag",
                "tag_entities",
                "tag_step",
                "select",
                "select_entities",
                "select_step",
            ):
                for fk in ("from_body_path", "target_path", "feature_path", "attach_to_path", "path", "step_path", "in_step_path"):
                    if isinstance(step.get(fk), str) and step[fk].strip():
                        step[fk] = str(resolve_local_path(step[fk], base_dir=recipe_base_dir))
                for lk in ("keepouts", "targets", "parts"):
                    if isinstance(step.get(lk), list):
                        for elem in step[lk]:
                            if isinstance(elem, dict) and not elem.get("handle") and not elem.get("in"):
                                pk = _first_present_key(elem, ("path", "step_path"))
                                if pk:
                                    lp = resolve_local_path(elem[pk], base_dir=recipe_base_dir)
                                    elem["path"] = str(lp)
                                    if not elem.get("id") and not elem.get("part_id") and not elem.get("name"):
                                        elem["id"] = lp.stem

        with tempfile.TemporaryDirectory(prefix="cegis_recipe_local_") as tdir:
            recipe_file = Path(tdir) / "recipe.json"
            recipe_file.write_text(json.dumps(staged_doc, ensure_ascii=False, indent=2), encoding="utf-8")
            proc = subprocess.run(
                [
                    str(local_bin),
                    "run-recipe",
                    *tol_flags,
                    "--recipe",
                    str(recipe_file),
                    "--out-dir",
                    str(effective_out_dir),
                ],
                capture_output=True,
                text=True,
            )
            parsed = _extract_last_json(proc.stdout)
            if parsed is None:
                raise CegisRecipeError(
                    f"run-recipe produced no JSON output (rc={proc.returncode}): {(proc.stderr or proc.stdout).strip()}"
                )
            return proc.returncode, parsed, (proc.stderr or "").strip()



def _make_oracle_verifier(
    *,
    mode: str,
    local_bin: Path,
    remote_host: str,
    remote_dir: str,
    tolerance_mode: str = "standard",
    sync_tol_mm: float = DEFAULT_SYNC_TOL_MM,
):
    """Build a standalone ExactOracle STEP verifier callable for ProjectRegistry."""

    def _verify(step_path: Path) -> Dict[str, Any]:
        if not step_path.is_file():
            return {"oracle_passed": False, "error": f"STEP file not found: {step_path}"}
        try:
            with CegisWorker(
                mode=mode,
                local_bin=local_bin,
                remote_host=remote_host,
                remote_dir=remote_dir,
                tolerance_mode=tolerance_mode,
                sync_tol_mm=sync_tol_mm,
                raise_on_error=False,
            ) as w:
                loaded = w.load_step(step_path, heal_ssi=True, check=False)
                if not loaded.get("ok") or not loaded.get("oracle_passed"):
                    return {
                        "oracle_passed": False,
                        "max_sync_err_mm": float(loaded.get("max_sync_err_mm", 1.0)),
                        "error": str(loaded.get("error") or "ExactOracle rejected STEP"),
                        "failures": loaded.get("failures", []),
                    }
                insp = w.inspect(loaded["handle"], check=False)
                max_sync = float(insp.get("max_sync_err_mm", loaded.get("max_sync_err_mm", 0.0)))
                passed = bool(insp.get("oracle_passed", False)) and (max_sync <= sync_tol_mm)
                out = dict(insp)
                out["oracle_passed"] = passed
                out["max_sync_err_mm"] = max_sync
                return out
        except Exception as exc:
            return {"oracle_passed": False, "error": str(exc)}

    return _verify


def run_recipe(
    recipe: Union[Dict[str, Any], str, Path],
    *,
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
    tolerance_mode: str = "standard",
    sync_tol_mm: Optional[float] = None,
    raise_on_error: bool = False,
) -> Dict[str, Any]:
    """Execute a multi-step B-Rep recipe in-memory and optionally commit to ProjectRegistry.

    When `project_id` is supplied, automatically verifies that the entire recipe and
    every exported STEP part passed `ExactOracle` (`max_sync_err_mm <= 1e-6`), and
    atomically commits a new `runs/projects/<project_id>/versions/vNNNN/` version.
    """
    resolved_mode, bin_path = resolve_execution_mode(mode=mode, local_bin=local_bin)
    r_host = (remote_host or os.environ.get("CEGIS_OFFLOAD_HOST") or "").strip()
    r_dir = (remote_dir or os.environ.get("CEGIS_OFFLOAD_DIR") or "").strip()

    recipe_doc, recipe_file_path, recipe_base_dir = _load_recipe_input(recipe)
    if "nodes" in recipe_doc and "steps" not in recipe_doc:
        return run_feature_dag(
            recipe,
            out_dir=out_dir,
            project_id=project_id,
            title=title,
            description=description,
            metadata=metadata,
            runs_dir=runs_dir,
            registry=registry,
            mode=mode,
            local_bin=local_bin,
            remote_host=remote_host,
            remote_dir=remote_dir,
            tolerance_mode=tolerance_mode,
            sync_tol_mm=sync_tol_mm,
            raise_on_error=raise_on_error,
        )
    clean_project_id = str(project_id or "").strip() or None

    temp_out_ctx: Optional[tempfile.TemporaryDirectory[str]] = None
    try:
        if out_dir is not None:
            effective_out = resolve_local_path(out_dir)
        elif clean_project_id is not None:
            temp_out_ctx = tempfile.TemporaryDirectory(prefix=f"cegis_recipe_commit_{clean_project_id}_")
            effective_out = Path(temp_out_ctx.name).resolve()
        else:
            effective_out = (recipe_base_dir or Path.cwd()).resolve()

        rc, report, stderr_txt = _execute_recipe_cli(
            recipe_doc,
            recipe_base_dir=recipe_base_dir,
            effective_out_dir=effective_out,
            mode=resolved_mode,
            local_bin=bin_path,
            remote_host=r_host,
            remote_dir=r_dir,
            tolerance_mode=tolerance_mode,
            sync_tol_mm=sync_tol_mm,
        )
        if recipe_file_path is not None:
            report["recipe_path"] = str(recipe_file_path)
        if stderr_txt:
            report["stderr"] = stderr_txt
        report["return_code"] = rc

        eff_tol_mode = (tolerance_mode or "standard").strip().lower()
        eff_sync_tol = (
            float(sync_tol_mm)
            if sync_tol_mm is not None
            else (1.0e-6 if eff_tol_mode == "strict" else (1.0e-3 if eff_tol_mode == "tolerant" else DEFAULT_SYNC_TOL_MM))
        )
        eff_commit_tol = min(MAX_SYNC_TOL_CAP_MM, max(MAX_VERTEX_TOL_MM, eff_sync_tol))

        if clean_project_id is not None:
            from cegitsu.project_registry import OracleGateRejectedError, ProjectRegistry

            reg = registry
            if reg is None:
                reg = ProjectRegistry(
                    runs_dir=get_runs_dir(runs_dir),
                    oracle_verifier=_make_oracle_verifier(
                        mode=resolved_mode,
                        local_bin=bin_path,
                        remote_host=r_host,
                        remote_dir=r_dir,
                        tolerance_mode=eff_tol_mode,
                        sync_tol_mm=eff_commit_tol,
                    ),
                )

            oracle_sum = report.get("oracle_summary") if isinstance(report.get("oracle_summary"), dict) else {}
            step_outputs = [
                f for f in report.get("output_files", [])
                if isinstance(f, dict) and f.get("kind") == "step"
            ]
            stl_outputs = [
                f for f in report.get("output_files", [])
                if isinstance(f, dict) and f.get("kind") == "stl"
            ]
            stl_by_part_id: Dict[str, Path] = {}
            stl_by_handle: Dict[str, Path] = {}
            for sf in stl_outputs:
                sp = Path(str(sf.get("path", ""))).resolve()
                if sp.is_file() and sf.get("watertight", True):
                    spid = str(sf.get("part_id") or sp.stem or "").strip()
                    shdl = str(sf.get("handle") or "").strip()
                    if spid:
                        stl_by_part_id[spid] = sp
                    if shdl:
                        stl_by_handle[shdl] = sp

            reject_reason: Optional[str] = None
            worst_sync_raw = oracle_sum.get("worst_sync_err_mm")
            worst_sync_val: Optional[float] = None
            if worst_sync_raw is not None and not isinstance(worst_sync_raw, bool):
                try:
                    worst_sync_val = float(worst_sync_raw)
                except (TypeError, ValueError):
                    worst_sync_val = None
            if not report.get("ok", False):
                reject_reason = str(report.get("error") or "One or more recipe steps failed")
                for s in report.get("steps", []):
                    if isinstance(s, dict) and not s.get("ok", False) and s.get("error"):
                        reject_reason = f"Step {s.get('step_index')} ({s.get('cmd')}): {s.get('error')}"
                        break
            elif worst_sync_val is not None and (not math.isfinite(worst_sync_val) or worst_sync_val > eff_commit_tol):
                reject_reason = (
                    f"ProjectRegistry commit requires <= {eff_commit_tol:g} mm (got {worst_sync_val:.6g} mm)"
                )
            elif not oracle_sum.get("all_passed", False) or not oracle_sum.get("within_tolerance", False):
                reject_reason = (
                    f"ExactOracle summary rejected recipe "
                    f"(worst_sync_err_mm={oracle_sum.get('worst_sync_err_mm')})"
                )
            elif not step_outputs:
                reject_reason = "Recipe produced zero STEP output parts (add at least one 'save_step' step)"

            parts_spec: List[Dict[str, Any]] = []
            if reject_reason is None:
                for idx, out_item in enumerate(step_outputs):
                    spath = Path(str(out_item.get("path", ""))).resolve()
                    pid = str(out_item.get("part_id") or spath.stem or f"part_{idx + 1}").strip()
                    max_sync = float(out_item.get("max_sync_err_mm", 1.0))
                    if not math.isfinite(max_sync) or max_sync > eff_commit_tol:
                        reject_reason = (
                            f"ProjectRegistry commit requires <= {eff_commit_tol:g} mm "
                            f"(got {max_sync:.6g} mm for part '{pid}')"
                        )
                        break
                    p_oracle_ok = (
                        bool(out_item.get("oracle_passed", False))
                        and bool(out_item.get("committed", False))
                        and (max_sync <= eff_commit_tol)
                        and spath.is_file()
                    )
                    part_entry: Dict[str, Any] = {
                        "part_id": pid,
                        "step_path": str(spath),
                        "label": str(out_item.get("label") or pid),
                        "oracle_report": {
                            "oracle_passed": p_oracle_ok,
                            "committed": bool(out_item.get("committed", False)),
                            "max_sync_err_mm": max_sync,
                            "stats": {
                                "V": int(out_item.get("vertices", 0)),
                                "E": int(out_item.get("edges", 0)),
                                "F": int(out_item.get("faces", 0)),
                                "volume_mm3": float(out_item.get("volume_mm3", 0.0)),
                                "max_sync_err_mm": max_sync,
                            },
                        },
                    }
                    if out_item.get("color"):
                        part_entry["color"] = str(out_item["color"])
                    if out_item.get("opacity") is not None:
                        part_entry["opacity"] = float(out_item["opacity"])
                    if out_item.get("visible") is not None:
                        part_entry["visible"] = bool(out_item["visible"])
                    ohdl = str(out_item.get("handle") or "").strip()
                    matched_stl = stl_by_part_id.get(pid) or (stl_by_handle.get(ohdl) if ohdl else None)
                    if matched_stl is not None and matched_stl.is_file():
                        part_entry["stl_path"] = str(matched_stl)
                    parts_spec.append(part_entry)

            if reject_reason is not None:
                report["registry_committed"] = False
                report["project_id"] = clean_project_id
                report["commit_rejected_reason"] = reject_reason
            else:
                ver_desc = str(title or description or recipe_doc.get("title") or recipe_doc.get("name") or "").strip()
                ver_meta = dict(metadata or {})
                if title:
                    ver_meta.setdefault("title", title)
                ver_meta.setdefault("total_elapsed_ms", report.get("total_elapsed_ms", 0.0))
                ver_meta.setdefault("worst_sync_err_mm", oracle_sum.get("worst_sync_err_mm", 0.0))

                try:
                    detail = reg.commit_version(
                        clean_project_id,
                        parts_spec,
                        recipe=recipe_doc,
                        description=ver_desc,
                        metadata=ver_meta,
                        max_sync_tol_mm=eff_commit_tol,
                    )
                    report["registry_committed"] = True
                    report["project_id"] = detail["project_id"]
                    report["version"] = detail["version"]
                    report["version_number"] = detail["manifest"].get("version_number")
                    report["version_dir"] = detail["version_dir"]
                    report["manifest_path"] = detail["manifest_path"]
                    report["audit_path"] = detail["audit_path"]
                    report["recipe_json_path"] = detail["recipe_path"]
                    report["comments_path"] = detail["comments_path"]
                    report["part_step_paths"] = detail["paths"]["part_step_paths"]
                    report["part_stl_paths"] = detail["paths"].get("part_stl_paths", {})
                    report["paths"] = detail["paths"]
                    report["commit_detail"] = detail

                    # If caller used ephemeral staging (no explicit out_dir), point output_files to registry paths
                    if temp_out_ctx is not None:
                        part_paths_map = detail["paths"]["part_step_paths"]
                        part_stl_map = detail["paths"].get("part_stl_paths", {})
                        for out_item in report.get("output_files", []):
                            if isinstance(out_item, dict) and out_item.get("kind") == "step":
                                pid = str(out_item.get("part_id") or "")
                                if pid in part_paths_map:
                                    out_item["path"] = part_paths_map[pid]
                            elif isinstance(out_item, dict) and out_item.get("kind") == "stl":
                                pid = str(out_item.get("part_id") or "")
                                if pid in part_stl_map:
                                    out_item["path"] = part_stl_map[pid]
                except OracleGateRejectedError as exc:
                    report["ok"] = False
                    report["registry_committed"] = False
                    report["project_id"] = clean_project_id
                    report["commit_rejected_reason"] = str(exc)
                    report["failed_parts"] = exc.failed_parts

        if raise_on_error:
            if not report.get("ok", False):
                raise CegisRecipeError(
                    str(report.get("commit_rejected_reason") or report.get("error") or "Recipe execution failed"),
                    report=report,
                )
            if clean_project_id is not None and not report.get("registry_committed", False):
                raise CegisRecipeError(
                    str(report.get("commit_rejected_reason") or "ProjectRegistry commit rejected"),
                    report=report,
                )
        return report
    finally:
        if temp_out_ctx is not None:
            temp_out_ctx.cleanup()


def run_feature_dag(
    dag: Union[Dict[str, Any], str, Path],
    *,
    param_overrides: Optional[Dict[str, Any]] = None,
    force_rebuild: bool = False,
    cache_dir: Optional[Union[str, Path]] = None,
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
    tolerance_mode: str = "standard",
    sync_tol_mm: Optional[float] = None,
    raise_on_error: bool = False,
) -> Dict[str, Any]:
    """Execute a parameterized declarative Feature DAG with content-addressed incremental caching."""
    from cegitsu.feature_dag import execute_feature_dag

    resolved_mode, bin_path = resolve_execution_mode(mode=mode, local_bin=local_bin)
    r_host = (remote_host or os.environ.get("CEGIS_OFFLOAD_HOST") or "").strip()
    r_dir = (remote_dir or os.environ.get("CEGIS_OFFLOAD_DIR") or "").strip()
    eff_runs = get_runs_dir(runs_dir)
    eff_cache = Path(cache_dir).expanduser().resolve() if cache_dir is not None else (eff_runs / ".dag_cache")
    eff_tol_mode = (tolerance_mode or "standard").strip().lower()
    eff_sync_tol = (
        float(sync_tol_mm)
        if sync_tol_mm is not None
        else (1.0e-6 if eff_tol_mode == "strict" else (1.0e-3 if eff_tol_mode == "tolerant" else DEFAULT_SYNC_TOL_MM))
    )

    return execute_feature_dag(
        dag,
        run_recipe_fn=run_recipe,
        load_recipe_fn=_load_recipe_input,
        resolve_path_fn=resolve_local_path,
        cache_dir=eff_cache,
        oracle_verifier=_make_oracle_verifier(
            mode=resolved_mode,
            local_bin=bin_path,
            remote_host=r_host,
            remote_dir=r_dir,
            tolerance_mode=eff_tol_mode,
            sync_tol_mm=eff_sync_tol,
        ),
        param_overrides=param_overrides,
        force_rebuild=force_rebuild,
        out_dir=out_dir,
        project_id=project_id,
        title=title,
        description=description,
        metadata=metadata,
        runs_dir=eff_runs,
        registry=registry,
        mode=mode,
        local_bin=local_bin,
        remote_host=remote_host,
        remote_dir=remote_dir,
        tolerance_mode=tolerance_mode,
        sync_tol_mm=sync_tol_mm,
        raise_on_error=raise_on_error,
    )


def run_recipe_and_commit(
    recipe: Union[Dict[str, Any], str, Path],
    project_id: str,
    *,
    title: str = "",
    description: str = "",
    metadata: Optional[Dict[str, Any]] = None,
    out_dir: Optional[Union[str, Path]] = None,
    runs_dir: Optional[Union[str, Path]] = None,
    registry: Any = None,
    mode: str = "auto",
    local_bin: Optional[Union[str, Path]] = None,
    remote_host: Optional[str] = None,
    remote_dir: Optional[str] = None,
    raise_on_error: bool = True,
) -> Dict[str, Any]:
    """Convenience helper executing `recipe`, asserting all parts pass ExactOracle, and committing `vNNNN`."""
    return run_recipe(
        recipe,
        out_dir=out_dir,
        project_id=project_id,
        title=title,
        description=description,
        metadata=metadata,
        runs_dir=runs_dir,
        registry=registry,
        mode=mode,
        local_bin=local_bin,
        remote_host=remote_host,
        remote_dir=remote_dir,
        raise_on_error=raise_on_error,
    )


def _cli_main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Zero-dependency cegis-brep Python SDK CLI")
    parser.add_argument("--recipe", required=True, help="Path to recipe.json")
    parser.add_argument("--out-dir", default=None, help="Optional output directory")
    parser.add_argument("--project-id", default=None, help="Optional ProjectRegistry project_id for auto-commit")
    parser.add_argument("--title", default="", help="Optional version title / description")
    parser.add_argument("--mode", default="auto", choices=["auto", "local"])
    args = parser.parse_args(argv)

    res = run_recipe(
        args.recipe,
        out_dir=args.out_dir,
        project_id=args.project_id,
        title=args.title,
        mode=args.mode,
        raise_on_error=False,
    )
    print(json.dumps(res, ensure_ascii=False, indent=2))
    if not res.get("ok", False):
        return 1
    if args.project_id and not res.get("registry_committed", False):
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(_cli_main())

CegitsuWorker = CegisWorker
