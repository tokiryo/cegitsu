#!/usr/bin/env python3
"""STEP -> `cegis-viewer-mesh-v1` JSON adapter for Cegitsu & p3cad."""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import tempfile
import threading
from pathlib import Path
from typing import Any, Callable, Dict, Optional, Protocol, Union

MESH_FORMAT_TAG = "cegis-viewer-mesh-v1"
REQUIRED_MESH_KEYS = ("positions", "normals", "indices", "faces", "edges")


class MeshBackend(Protocol):
    def export_mesh_json_bytes(self, step_path: Path) -> bytes:
        ...

    def audit_step(self, step_path: Path) -> Dict[str, Any]:
        ...


def validate_and_normalize_mesh(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Validate that a mesh dict satisfies the `cegis-viewer-mesh-v1` JSON contract."""
    if not isinstance(payload, dict):
        raise ValueError("Mesh payload must be a JSON object")
    for key in REQUIRED_MESH_KEYS:
        if key not in payload or not isinstance(payload[key], list):
            raise ValueError(f"Mesh payload missing required list field '{key}'")

    positions = payload["positions"]
    normals = payload["normals"]
    indices = payload["indices"]
    if len(positions) % 3 != 0:
        raise ValueError(f"'positions' length ({len(positions)}) must be divisible by 3")
    if len(normals) != len(positions):
        raise ValueError(
            f"'normals' length ({len(normals)}) must match 'positions' length ({len(positions)})"
        )
    if len(indices) % 3 != 0:
        raise ValueError(f"'indices' length ({len(indices)}) must be divisible by 3")

    vertex_count = len(positions) // 3
    for offset, index in enumerate(indices):
        if isinstance(index, bool) or not isinstance(index, int) or not 0 <= index < vertex_count:
            raise ValueError(
                f"indices[{offset}] = {index!r} must be an integer in [0, {vertex_count})"
            )

    out = dict(payload)
    out.setdefault("format", MESH_FORMAT_TAG)
    if (
        not isinstance(out.get("bbox_min"), list)
        or len(out["bbox_min"]) != 3
        or not isinstance(out.get("bbox_max"), list)
        or len(out["bbox_max"]) != 3
    ):
        if positions:
            xs = positions[0::3]
            ys = positions[1::3]
            zs = positions[2::3]
            out["bbox_min"] = [float(min(xs)), float(min(ys)), float(min(zs))]
            out["bbox_max"] = [float(max(xs)), float(max(ys)), float(max(zs))]
        else:
            out["bbox_min"] = [0.0, 0.0, 0.0]
            out["bbox_max"] = [0.0, 0.0, 0.0]
    return out


class CegitsuCliMeshBackend:
    """CAD kernel adapter backed by the local Cegitsu native binary."""

    def __init__(self, runner: Any = None) -> None:
        self._runner = runner
        self._runner_lock = threading.Lock()

    def _get_runner(self) -> Any:
        if self._runner is None:
            with self._runner_lock:
                if self._runner is None:
                    from cegitsu.mcp_server import CegitsuRunner

                    self._runner = CegitsuRunner()
        return self._runner

    def export_mesh_json_bytes(self, step_path: Path) -> bytes:
        runner = self._get_runner()
        with tempfile.TemporaryDirectory(prefix="cegitsu_view_") as tdir:
            tmp_json = Path(tdir) / "mesh.json"
            rc, parsed, detail = runner.run_cli(
                "export-viewer-mesh",
                ["--in", "@IN:in", "--out", "@OUT:out"],
                {"in": step_path},
                {"out": tmp_json},
            )
            if rc != 0 or not tmp_json.is_file():
                raise RuntimeError(f"export-viewer-mesh failed (rc={rc}): {detail}")
            raw_bytes = tmp_json.read_bytes()
            if not raw_bytes:
                raise RuntimeError(f"Empty mesh output for {step_path.name}: {parsed or detail}")
            return raw_bytes

    def audit_step(self, step_path: Path) -> Dict[str, Any]:
        if not step_path.is_file():
            return {"oracle_passed": False, "error": f"STEP file not found: {step_path}"}
        head = step_path.read_bytes()[:4096]
        if b"ISO-10303-21" not in head:
            return {
                "oracle_passed": False,
                "error": f"Invalid STEP header (missing ISO-10303-21): {step_path.name}",
            }
        runner = self._get_runner()
        try:
            rc, parsed, detail = runner.run_cli(
                "inspect-step",
                ["--in", "@IN:in"],
                {"in": step_path},
                {},
            )
        except Exception as exc:
            return {"oracle_passed": False, "error": str(exc)}
        if rc != 0 or not isinstance(parsed, dict):
            return {
                "oracle_passed": False,
                "rc": rc,
                "error": detail or "inspect-step returned no JSON audit",
            }
        stats = parsed.get("stats") if isinstance(parsed.get("stats"), dict) else {}
        max_sync = parsed.get("max_sync_err_mm", stats.get("max_sync_err_mm"))
        oracle_ok = bool(parsed.get("oracle_passed", False))
        if oracle_ok and max_sync is not None and float(max_sync) > 1e-6:
            oracle_ok = False
        result = dict(parsed)
        result["oracle_passed"] = oracle_ok
        if max_sync is not None:
            result["max_sync_err_mm"] = float(max_sync)
        return result


CegisCliMeshBackend = CegitsuCliMeshBackend


class CallableMeshBackend:
    def __init__(
        self,
        mesh_fn: Callable[[Path], Union[Dict[str, Any], bytes]],
        audit_fn: Optional[Callable[[Path], Dict[str, Any]]] = None,
    ) -> None:
        self._mesh_fn = mesh_fn
        self._audit_fn = audit_fn

    def export_mesh_json_bytes(self, step_path: Path) -> bytes:
        res = self._mesh_fn(step_path)
        if isinstance(res, bytes):
            return res
        normalized = validate_and_normalize_mesh(res)
        return json.dumps(normalized, ensure_ascii=False, separators=(",", ":")).encode("utf-8")

    def audit_step(self, step_path: Path) -> Dict[str, Any]:
        if self._audit_fn is not None:
            return dict(self._audit_fn(step_path))
        mesh_raw = self.export_mesh_json_bytes(step_path)
        parsed = json.loads(mesh_raw.decode("utf-8"))
        return {
            "oracle_passed": bool(parsed.get("oracle_passed", True)),
            "max_sync_err_mm": float(parsed.get("max_sync_err_mm", 0.0)),
        }


class MeshAdapter:
    def __init__(
        self,
        cache_dir: Optional[Path] = None,
        backend: Optional[MeshBackend] = None,
    ) -> None:
        from cegitsu.binary_manager import default_cache_root

        self.cache_dir = (cache_dir or (default_cache_root() / "viewer_mesh_cache")).resolve()
        self._backend: MeshBackend = backend or CegitsuCliMeshBackend()
        self._lock = threading.Lock()

    def audit_step(self, step_path: Path) -> Dict[str, Any]:
        return self._backend.audit_step(step_path)

    def get_cached_mesh_gz(self, step_path: Path, *, use_cache: bool = True) -> bytes:
        if not step_path.is_file():
            raise FileNotFoundError(f"STEP file not found: {step_path}")
        digest = hashlib.sha256(step_path.read_bytes()).hexdigest()[:20]
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        # v1 entries may contain unchecked vertex references.
        gz_cache = self.cache_dir / f"{digest}.v2.json.gz"
        if use_cache and gz_cache.is_file():
            return gz_cache.read_bytes()

        with self._lock:
            if use_cache and gz_cache.is_file():
                return gz_cache.read_bytes()
            raw_bytes = self._backend.export_mesh_json_bytes(step_path)
            parsed = json.loads(raw_bytes.decode("utf-8"))
            normalized = validate_and_normalize_mesh(parsed)
            canonical_bytes = json.dumps(
                normalized, ensure_ascii=False, separators=(",", ":")
            ).encode("utf-8")
            gz_bytes = gzip.compress(canonical_bytes, compresslevel=6)
            if use_cache:
                tmp_gz = self.cache_dir / f".tmp.{os.getpid()}.{threading.get_ident()}.{digest}.gz"
                tmp_gz.write_bytes(gz_bytes)
                tmp_gz.replace(gz_cache)
            return gz_bytes

    def get_mesh_dict(self, step_path: Path, *, use_cache: bool = True) -> Dict[str, Any]:
        gz_bytes = self.get_cached_mesh_gz(step_path, use_cache=use_cache)
        return json.loads(gzip.decompress(gz_bytes).decode("utf-8"))
