#!/usr/bin/env python3
"""Project x Version B-Rep registry with ExactOracle commit gating (Python stdlib only).

Canonical layout:
  runs/projects/<project_id>/versions/vNNNN/
    manifest.json
    recipe.json
    audit.json
    comments.json
    parts/<part_id>.step  (and optional <part_id>.stl)
    screenshots/<shot_id>_annotated.png, <shot_id>_raw.png, <shot_id>.json

Also maintains full backward-compatible fallback for standalone `runs/*.step`
and `runs/viewer_comments.json`.
"""

from __future__ import annotations

import base64
try:
    import fcntl
except ImportError:
    fcntl = None  # type: ignore[assignment]
import hashlib
import json
import math
import os
import re
import shutil
import struct
import tempfile
import threading
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence, Tuple

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_RUNS_DIR = Path(os.environ.get("CEGITSU_RUNS_DIR", "")).expanduser().resolve() if os.environ.get("CEGITSU_RUNS_DIR", "").strip() else (Path.home() / ".cegitsu" / "runs")

PNG_MAGIC = b"\x89PNG\r\n\x1a\n"
ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
VERSION_DIR_RE = re.compile(r"^v(\d{4,})$")
VERSION_INPUT_RE = re.compile(r"^v?(\d+)$", re.IGNORECASE)

DEFAULT_PART_PALETTE = [
    "#60a5fa",
    "#34d399",
    "#f59e0b",
    "#f472b6",
    "#a78bfa",
    "#38bdf8",
    "#fb7185",
    "#4ade80",
]
SINGLE_PART_DEFAULT_COLOR = "#e8eef5"

PREFERRED_LEGACY_ORDER: List[str] = []


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def validate_identifier(raw: Any, label: str = "identifier") -> str:
    val = str(raw or "").strip()
    if not val or ".." in val or not ID_RE.fullmatch(val):
        raise ValueError(f"Invalid {label}: {raw!r}")
    return val


def normalize_version_tag(version: Any) -> str:
    raw = str(version or "").strip()
    m = VERSION_INPUT_RE.fullmatch(raw)
    if not m:
        raise ValueError(f"Invalid version specifier: {version!r}")
    num = int(m.group(1))
    if num <= 0:
        raise ValueError(f"Version number must be >= 1: {version!r}")
    return f"v{num:04d}"


def decode_png_payload(payload: bytes | str) -> bytes:
    if isinstance(payload, bytes):
        raw = payload
    elif isinstance(payload, str):
        s = payload.strip()
        if s.startswith("data:"):
            comma = s.find(",")
            if comma < 0:
                raise ValueError("Malformed PNG data URL")
            s = s[comma + 1 :]
        raw = base64.b64decode(s, validate=False)
    else:
        raise ValueError("PNG payload must be bytes or base64/data-URL string")
    if len(raw) < 24 or not raw.startswith(PNG_MAGIC):
        raise ValueError("Invalid PNG payload (missing PNG signature)")
    return raw


def _atomic_write_json(target: Path, data: Any) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.parent / f".tmp.{os.getpid()}.{threading.get_ident()}.{target.name}"
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    tmp.replace(target)


def _resolve_allowed_source_path(
    raw_path: Any,
    allowed_dirs: Optional[Sequence[Path]],
    label: str,
) -> Path:
    resolved = Path(str(raw_path)).expanduser().resolve()
    if allowed_dirs is not None:
        normalized_dirs = [Path(d).expanduser().resolve() for d in allowed_dirs]
        if not any(resolved.is_relative_to(base) for base in normalized_dirs):
            raise ValueError(
                f"{label} must reside inside an allowed staging directory"
            )
    return resolved


def _is_plausible_stl_bytes(raw: bytes) -> bool:
    if not raw:
        return False
    if len(raw) >= 84:
        tri_count = struct.unpack_from("<I", raw, 80)[0]
        if 84 + 50 * tri_count == len(raw):
            return True
    head = raw[:4096].lstrip()
    if head.startswith(b"solid") and b"endsolid" in raw:
        return True
    return False


class OracleGateRejectedError(ValueError):
    """Raised when one or more parts fail ExactOracle during version commit."""

    def __init__(
        self,
        project_id: str,
        failed_parts: List[Dict[str, Any]],
        audit_results: Dict[str, Dict[str, Any]],
    ) -> None:
        self.project_id = project_id
        self.failed_parts = failed_parts
        self.audit_results = audit_results
        summary = ", ".join(
            f"{item['part_id']} ({item.get('reason', 'oracle_passed=False')})"
            for item in failed_parts
        )
        super().__init__(
            f"ExactOracle gate rejected commit for project '{project_id}': {summary}"
        )


class ProjectRegistry:
    """Thread- and process-safe registry managing `runs/projects/<project_id>/versions/vNNNN/`."""

    def __init__(
        self,
        runs_dir: Optional[Path] = None,
        oracle_verifier: Optional[Callable[[Path], Dict[str, Any]]] = None,
    ) -> None:
        self.runs_dir = (runs_dir or DEFAULT_RUNS_DIR).resolve()
        self.projects_root = self.runs_dir / "projects"
        self.legacy_uploads_dir = self.runs_dir / "uploads"
        self.legacy_comments_file = self.runs_dir / "viewer_comments.json"
        self.legacy_screenshots_root = self.runs_dir / "screenshots" / "legacy"
        self._oracle_verifier = oracle_verifier
        self._lock = threading.RLock()

    def set_oracle_verifier(self, verifier: Optional[Callable[[Path], Dict[str, Any]]]) -> None:
        with self._lock:
            self._oracle_verifier = verifier

    @contextmanager
    def _project_flock(self, lock_file: Path) -> Iterator[None]:
        lock_file.parent.mkdir(parents=True, exist_ok=True)
        with self._lock:
            with open(lock_file, "a+", encoding="utf-8") as fh:
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
                try:
                    yield
                finally:
                    fcntl.flock(fh.fileno(), fcntl.LOCK_UN)

    # ------------------------------------------------------------------
    # Legacy standalone STEP fallback (`runs/*.step`, `runs/uploads/*.step`)
    # ------------------------------------------------------------------

    def list_legacy_models(self) -> List[Dict[str, Any]]:
        found: Dict[str, Path] = {}
        for base in (self.runs_dir, self.legacy_uploads_dir):
            if not base.is_dir():
                continue
            for p in sorted(base.iterdir()):
                if not p.is_file() or p.suffix.lower() not in {".step", ".stp"}:
                    continue
                rel = str(p.relative_to(self.runs_dir)).replace("\\", "/")
                found[rel] = p.resolve()

        ordered_names: List[str] = []
        for name in PREFERRED_LEGACY_ORDER:
            if name in found:
                ordered_names.append(name)
        for name in sorted(found.keys()):
            if name not in ordered_names:
                ordered_names.append(name)

        return [
            {
                "model": rel,
                "name": Path(rel).name,
                "step_path": str(found[rel]),
            }
            for rel in ordered_names
        ]

    def list_legacy_model_names(self) -> List[str]:
        return [m["model"] for m in self.list_legacy_models()]

    def resolve_legacy_model_path(self, model_name: str) -> Optional[Path]:
        clean = str(model_name or "").strip().replace("\\", "/")
        if not clean or clean.startswith("/") or ".." in Path(clean).parts:
            return None
        candidate = (self.runs_dir / clean).resolve()
        try:
            candidate.relative_to(self.runs_dir)
        except ValueError:
            return None
        if candidate.is_file() and candidate.suffix.lower() in {".step", ".stp"}:
            return candidate
        if self.legacy_uploads_dir.is_dir():
            up_cand = (self.legacy_uploads_dir / Path(clean).name).resolve()
            try:
                up_cand.relative_to(self.runs_dir)
            except ValueError:
                return None
            if up_cand.is_file() and up_cand.suffix.lower() in {".step", ".stp"}:
                return up_cand
        return None

    # ------------------------------------------------------------------
    # Project & Version Discovery / Commit
    # ------------------------------------------------------------------

    def _list_version_tags_in(self, versions_dir: Path) -> List[str]:
        if not versions_dir.is_dir():
            return []
        pairs: List[Tuple[int, str]] = []
        for entry in versions_dir.iterdir():
            if not entry.is_dir():
                continue
            m = VERSION_DIR_RE.fullmatch(entry.name)
            if m and (entry / "manifest.json").is_file():
                pairs.append((int(m.group(1)), entry.name))
        pairs.sort(key=lambda item: item[0])
        return [tag for _, tag in pairs]

    def resolve_version(self, project_id: str, version: Optional[str] = None) -> str:
        pid = validate_identifier(project_id, "project_id")
        versions_dir = self.projects_root / pid / "versions"
        tags = self._list_version_tags_in(versions_dir)
        if not tags:
            raise FileNotFoundError(f"Project '{pid}' has no committed versions")
        if version is None or str(version).strip() in ("", "latest"):
            return tags[-1]
        norm = normalize_version_tag(version)
        if norm not in tags:
            raise FileNotFoundError(f"Version '{norm}' not found in project '{pid}'")
        return norm

    def commit_version(
        self,
        project_id: str,
        parts: List[Dict[str, Any]],
        *,
        recipe: Optional[Dict[str, Any]] = None,
        description: str = "",
        metadata: Optional[Dict[str, Any]] = None,
        oracle_verifier: Optional[Callable[[Path], Dict[str, Any]]] = None,
        allow_client_oracle_report: bool = True,
        allowed_source_dirs: Optional[Sequence[Path]] = None,
        max_sync_tol_mm: float = 1.0e-4,
    ) -> Dict[str, Any]:
        """Commit a new version `vNNNN` iff EVERY part passes ExactOracle.

        If any part fails ExactOracle (or has missing/corrupt STEP content),
        rejects without allocating a version number or leaving version folders.
        """
        pid = validate_identifier(project_id, "project_id")
        if not isinstance(parts, list) or len(parts) == 0:
            raise ValueError("commit_version requires a non-empty 'parts' list")

        verifier = oracle_verifier or self._oracle_verifier
        multi_part = len(parts) > 1

        normalized_specs: List[Dict[str, Any]] = []
        seen_part_ids: set[str] = set()
        for idx, raw_part in enumerate(parts):
            if not isinstance(raw_part, dict):
                raise ValueError(f"Part entry at index {idx} must be a dict")
            default_pid = "main" if (len(parts) == 1 and not raw_part.get("part_id")) else ""
            raw_pid = raw_part.get("part_id") or default_pid
            part_id = validate_identifier(raw_pid, "part_id")
            if part_id in seen_part_ids:
                raise ValueError(f"Duplicate part_id '{part_id}' in commit_version")
            seen_part_ids.add(part_id)
            normalized_specs.append({**raw_part, "part_id": part_id})

        with tempfile.TemporaryDirectory(prefix=f"cegis_stage_{pid}_") as tmp_root_str:
            tmp_root = Path(tmp_root_str)
            tmp_parts_dir = tmp_root / "parts"
            tmp_parts_dir.mkdir(parents=True, exist_ok=True)

            failed_parts: List[Dict[str, Any]] = []
            audit_results: Dict[str, Dict[str, Any]] = {}
            prepared_parts: List[Dict[str, Any]] = []
            overall_max_sync = 0.0

            for idx, spec in enumerate(normalized_specs):
                part_id = spec["part_id"]
                dst_step = tmp_parts_dir / f"{part_id}.step"

                # Stage STEP content
                step_bytes: Optional[bytes] = None
                if spec.get("step_bytes") is not None:
                    raw_b = spec["step_bytes"]
                    step_bytes = raw_b if isinstance(raw_b, bytes) else str(raw_b).encode("utf-8")
                elif spec.get("step_text") is not None:
                    step_bytes = str(spec["step_text"]).encode("utf-8")
                elif spec.get("step_path"):
                    src_step = _resolve_allowed_source_path(
                        spec["step_path"],
                        allowed_source_dirs,
                        f"Part '{part_id}' step_path",
                    )
                    if src_step.is_file():
                        step_bytes = src_step.read_bytes()
                    else:
                        report = {
                            "oracle_passed": False,
                            "error": f"STEP file not found: {src_step}",
                        }
                        audit_results[part_id] = report
                        failed_parts.append(
                            {
                                "part_id": part_id,
                                "reason": report["error"],
                                "audit": report,
                            }
                        )
                        continue
                else:
                    report = {
                        "oracle_passed": False,
                        "error": f"Part '{part_id}' missing step_path / step_bytes",
                    }
                    audit_results[part_id] = report
                    failed_parts.append(
                        {"part_id": part_id, "reason": report["error"], "audit": report}
                    )
                    continue

                if not step_bytes or b"ISO-10303-21" not in step_bytes[:8192]:
                    report = {
                        "oracle_passed": False,
                        "error": f"Part '{part_id}' does not contain a valid ISO-10303-21 STEP header",
                    }
                    audit_results[part_id] = report
                    failed_parts.append(
                        {"part_id": part_id, "reason": report["error"], "audit": report}
                    )
                    continue

                dst_step.write_bytes(step_bytes)

                # Optional STL staging
                stl_rel_path: Optional[str] = None
                if spec.get("stl_bytes") is not None:
                    dst_stl = tmp_parts_dir / f"{part_id}.stl"
                    raw_stl = spec["stl_bytes"]
                    stl_data = (
                        raw_stl if isinstance(raw_stl, bytes) else base64.b64decode(str(raw_stl))
                    )
                    if allowed_source_dirs is not None and not _is_plausible_stl_bytes(stl_data):
                        raise ValueError(f"Part '{part_id}' stl_bytes is not a valid STL payload")
                    dst_stl.write_bytes(stl_data)
                    stl_rel_path = f"parts/{part_id}.stl"
                elif spec.get("stl_path"):
                    src_stl = _resolve_allowed_source_path(
                        spec["stl_path"],
                        allowed_source_dirs,
                        f"Part '{part_id}' stl_path",
                    )
                    if src_stl.is_file():
                        stl_data = src_stl.read_bytes()
                        if allowed_source_dirs is not None and not _is_plausible_stl_bytes(stl_data):
                            raise ValueError(f"Part '{part_id}' stl_path is not a valid STL file")
                        dst_stl = tmp_parts_dir / f"{part_id}.stl"
                        dst_stl.write_bytes(stl_data)
                        stl_rel_path = f"parts/{part_id}.stl"
                    elif allowed_source_dirs is not None:
                        raise ValueError(f"Part '{part_id}' stl_path not found: {src_stl}")

                # ExactOracle verification
                if not allow_client_oracle_report:
                    if verifier is None:
                        report = {
                            "oracle_passed": False,
                            "error": (
                                f"No ExactOracle verifier configured for server-enforced verification of part '{part_id}'"
                            ),
                        }
                    else:
                        report = dict(verifier(dst_step))
                else:
                    explicit_report = spec.get("oracle_report")
                    has_explicit_bool = "oracle_passed" in spec
                    if isinstance(explicit_report, dict):
                        report = dict(explicit_report)
                        if spec.get("verify_with_oracle", False) and verifier is not None:
                            live = dict(verifier(dst_step))
                            if not live.get("oracle_passed", False):
                                report = live
                    elif has_explicit_bool:
                        report = {
                            "oracle_passed": bool(spec["oracle_passed"]),
                        }
                        if "max_sync_err_mm" in spec and spec["max_sync_err_mm"] is not None:
                            report["max_sync_err_mm"] = float(spec["max_sync_err_mm"])
                        if spec.get("oracle_passed") and spec.get("verify_with_oracle", False) and verifier is not None:
                            live = dict(verifier(dst_step))
                            report.update(live)
                    else:
                        if verifier is None:
                            report = {
                                "oracle_passed": False,
                                "error": (
                                    f"No ExactOracle verifier configured and no oracle_report supplied for part '{part_id}'"
                                ),
                            }
                        else:
                            report = dict(verifier(dst_step))

                eff_commit_tol = min(1.0e-2, max(1.0e-6, float(max_sync_tol_mm)))
                stats = report.get("stats") if isinstance(report.get("stats"), dict) else {}
                max_sync_raw = report.get("max_sync_err_mm", stats.get("max_sync_err_mm"))
                max_sync_val = float(max_sync_raw) if max_sync_raw is not None else 0.0
                passed = bool(report.get("oracle_passed", False))
                reason = str(report.get("error") or "")
                if passed and max_sync_raw is not None and (not math.isfinite(max_sync_val) or max_sync_val > eff_commit_tol):
                    passed = False
                    reason = f"ProjectRegistry commit requires <= {eff_commit_tol:g} mm (got {max_sync_val:.6g} mm)"
                report["oracle_passed"] = passed
                report["max_sync_err_mm"] = max_sync_val
                report["strict_passed"] = bool(passed and math.isfinite(max_sync_val) and max_sync_val <= 1.0e-6)
                audit_results[part_id] = report

                if not passed:
                    failed_parts.append(
                        {
                            "part_id": part_id,
                            "reason": reason or "ExactOracle returned oracle_passed=False",
                            "audit": report,
                        }
                    )
                    continue

                if max_sync_val > overall_max_sync:
                    overall_max_sync = max_sync_val

                default_color = (
                    DEFAULT_PART_PALETTE[idx % len(DEFAULT_PART_PALETTE)]
                    if multi_part
                    else SINGLE_PART_DEFAULT_COLOR
                )
                color = str(spec.get("color") or default_color).strip()
                opacity = max(0.05, min(1.0, float(spec.get("opacity", 1.0))))
                visible = bool(spec.get("visible", True))
                sha256_hex = hashlib.sha256(step_bytes).hexdigest()

                prepared_parts.append(
                    {
                        "part_id": part_id,
                        "label": str(spec.get("label") or part_id),
                        "step_rel_path": f"parts/{part_id}.step",
                        "stl_rel_path": stl_rel_path,
                        "sha256": sha256_hex,
                        "size_bytes": len(step_bytes),
                        "color": color,
                        "opacity": opacity,
                        "visible": visible,
                        "oracle_passed": True,
                        "max_sync_err_mm": max_sync_val,
                    }
                )

            if failed_parts:
                raise OracleGateRejectedError(pid, failed_parts, audit_results)

            # All parts passed ExactOracle! Allocate vNNNN atomically under flock.
            self.runs_dir.mkdir(parents=True, exist_ok=True)
            global_lock = self.runs_dir / ".projects_registry.lock"
            with self._project_flock(global_lock):
                project_dir = self.projects_root / pid
                versions_dir = project_dir / "versions"
                versions_dir.mkdir(parents=True, exist_ok=True)

                existing_tags = self._list_version_tags_in(versions_dir)
                existing_nums = [
                    int(VERSION_DIR_RE.fullmatch(t).group(1))  # type: ignore[union-attr]
                    for t in existing_tags
                ]
                next_num = max(existing_nums, default=0) + 1
                version_tag = f"v{next_num:04d}"
                parent_version = existing_tags[-1] if existing_tags else None
                now_iso = utc_now_iso()

                stage_ver_dir = versions_dir / f".staging_{version_tag}_{uuid.uuid4().hex[:8]}"
                if stage_ver_dir.exists():
                    shutil.rmtree(stage_ver_dir)
                stage_ver_dir.mkdir(parents=True, exist_ok=True)

                try:
                    shutil.copytree(tmp_parts_dir, stage_ver_dir / "parts")
                    (stage_ver_dir / "screenshots").mkdir(parents=True, exist_ok=True)

                    manifest_doc = {
                        "schema": "cegis-project-manifest-v1",
                        "project_id": pid,
                        "version": version_tag,
                        "version_number": next_num,
                        "parent_version": parent_version,
                        "description": str(description or ""),
                        "created_at": now_iso,
                        "part_count": len(prepared_parts),
                        "parts": prepared_parts,
                        "metadata": dict(metadata or {}),
                    }
                    recipe_doc = {
                        "schema": "cegis-project-recipe-v1",
                        "project_id": pid,
                        "version": version_tag,
                        "created_at": now_iso,
                        "recipe": dict(recipe or {}),
                    }
                    audit_doc = {
                        "schema": "cegis-project-audit-v1",
                        "project_id": pid,
                        "version": version_tag,
                        "committed_at": now_iso,
                        "all_oracle_passed": True,
                        "part_count": len(prepared_parts),
                        "max_sync_err_mm": overall_max_sync,
                        "parts": audit_results,
                    }
                    comments_doc = {
                        "schema": "cegis-project-comments-v1",
                        "project_id": pid,
                        "version": version_tag,
                        "comments": [],
                        "screenshots": [],
                    }

                    _atomic_write_json(stage_ver_dir / "manifest.json", manifest_doc)
                    _atomic_write_json(stage_ver_dir / "recipe.json", recipe_doc)
                    _atomic_write_json(stage_ver_dir / "audit.json", audit_doc)
                    _atomic_write_json(stage_ver_dir / "comments.json", comments_doc)

                    final_ver_dir = versions_dir / version_tag
                    os.replace(stage_ver_dir, final_ver_dir)
                except Exception:
                    if stage_ver_dir.exists():
                        shutil.rmtree(stage_ver_dir, ignore_errors=True)
                    raise

        return self.get_version_detail(pid, version_tag)

    def list_projects(self, *, include_legacy: bool = True) -> Dict[str, Any]:
        projects: List[Dict[str, Any]] = []
        if self.projects_root.is_dir():
            for pdir in sorted(self.projects_root.iterdir()):
                if not pdir.is_dir() or pdir.name.startswith("."):
                    continue
                versions_dir = pdir / "versions"
                tags = self._list_version_tags_in(versions_dir)
                if not tags:
                    continue
                latest = tags[-1]
                latest_manifest_path = (versions_dir / latest / "manifest.json").resolve()
                try:
                    manifest = json.loads(latest_manifest_path.read_text(encoding="utf-8"))
                except (OSError, json.JSONDecodeError):
                    manifest = {}
                part_ids = [
                    str(pt.get("part_id", ""))
                    for pt in manifest.get("parts", [])
                    if isinstance(pt, dict) and pt.get("part_id")
                ]
                projects.append(
                    {
                        "project_id": pdir.name,
                        "project_dir": str(pdir.resolve()),
                        "versions_dir": str(versions_dir.resolve()),
                        "versions": tags,
                        "version_count": len(tags),
                        "latest_version": latest,
                        "latest_manifest_path": str(latest_manifest_path),
                        "part_ids": part_ids,
                        "updated_at": str(manifest.get("created_at", "")),
                        "description": str(manifest.get("description", "")),
                    }
                )

        result: Dict[str, Any] = {
            "projects": projects,
            "project_count": len(projects),
            "projects_root": str(self.projects_root.resolve()),
        }
        if include_legacy:
            result["legacy_models"] = self.list_legacy_models()
        return result

    def get_project(self, project_id: str) -> Dict[str, Any]:
        pid = validate_identifier(project_id, "project_id")
        pdir = (self.projects_root / pid).resolve()
        versions_dir = pdir / "versions"
        tags = self._list_version_tags_in(versions_dir)
        if not tags:
            raise FileNotFoundError(f"Project '{pid}' not found")
        versions_meta: List[Dict[str, Any]] = []
        for tag in tags:
            m_path = versions_dir / tag / "manifest.json"
            try:
                m = json.loads(m_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                m = {}
            versions_meta.append(
                {
                    "version": tag,
                    "version_number": m.get("version_number"),
                    "created_at": m.get("created_at", ""),
                    "description": m.get("description", ""),
                    "part_count": m.get("part_count", len(m.get("parts", []))),
                    "parts": m.get("parts", []),
                    "manifest_path": str(m_path.resolve()),
                }
            )
        return {
            "project_id": pid,
            "project_dir": str(pdir),
            "versions_dir": str(versions_dir),
            "versions": tags,
            "version_count": len(tags),
            "latest_version": tags[-1],
            "version_summaries": versions_meta,
        }

    def _read_version_comments_doc(self, comments_path: Path, pid: str, ver: str) -> Dict[str, Any]:
        if not comments_path.is_file():
            return {
                "schema": "cegis-project-comments-v1",
                "project_id": pid,
                "version": ver,
                "comments": [],
                "screenshots": [],
            }
        try:
            raw = json.loads(comments_path.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                return {
                    "schema": "cegis-project-comments-v1",
                    "project_id": pid,
                    "version": ver,
                    "comments": [x for x in raw if isinstance(x, dict)],
                    "screenshots": [],
                }
            if isinstance(raw, dict):
                return {
                    "schema": str(raw.get("schema") or "cegis-project-comments-v1"),
                    "project_id": pid,
                    "version": ver,
                    "comments": [x for x in raw.get("comments", []) if isinstance(x, dict)],
                    "screenshots": [x for x in raw.get("screenshots", []) if isinstance(x, dict)],
                }
        except (OSError, json.JSONDecodeError):
            pass
        return {
            "schema": "cegis-project-comments-v1",
            "project_id": pid,
            "version": ver,
            "comments": [],
            "screenshots": [],
        }

    def _enrich_screenshot_record(self, rec: Dict[str, Any], screenshots_dir: Path) -> Dict[str, Any]:
        out = dict(rec)
        sid = str(out.get("screenshot_id") or out.get("id") or "")
        ann = out.get("annotated_png_path")
        raw = out.get("raw_png_path")
        meta = out.get("metadata_json_path")
        if ann:
            p = Path(str(ann))
            out["annotated_png_path"] = str(p.resolve() if p.is_absolute() else (screenshots_dir / p).resolve())
        elif sid and (screenshots_dir / f"{sid}_annotated.png").is_file():
            out["annotated_png_path"] = str((screenshots_dir / f"{sid}_annotated.png").resolve())

        if raw:
            p = Path(str(raw))
            out["raw_png_path"] = str(p.resolve() if p.is_absolute() else (screenshots_dir / p).resolve())
        elif sid and (screenshots_dir / f"{sid}_raw.png").is_file():
            out["raw_png_path"] = str((screenshots_dir / f"{sid}_raw.png").resolve())

        if meta:
            p = Path(str(meta))
            out["metadata_json_path"] = str(p.resolve() if p.is_absolute() else (screenshots_dir / p).resolve())
        elif sid and (screenshots_dir / f"{sid}.json").is_file():
            out["metadata_json_path"] = str((screenshots_dir / f"{sid}.json").resolve())
        return out

    def get_version_detail(self, project_id: str, version: Optional[str] = None) -> Dict[str, Any]:
        pid = validate_identifier(project_id, "project_id")
        ver = self.resolve_version(pid, version)
        ver_dir = (self.projects_root / pid / "versions" / ver).resolve()
        manifest_path = ver_dir / "manifest.json"
        recipe_path = ver_dir / "recipe.json"
        audit_path = ver_dir / "audit.json"
        comments_path = ver_dir / "comments.json"
        parts_dir = ver_dir / "parts"
        screenshots_dir = ver_dir / "screenshots"

        manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.is_file() else {}
        recipe = json.loads(recipe_path.read_text(encoding="utf-8")) if recipe_path.is_file() else {}
        audit = json.loads(audit_path.read_text(encoding="utf-8")) if audit_path.is_file() else {}
        cdoc = self._read_version_comments_doc(comments_path, pid, ver)

        part_step_paths: Dict[str, str] = {}
        part_stl_paths: Dict[str, str] = {}
        enriched_parts: List[Dict[str, Any]] = []
        for pt in manifest.get("parts", []):
            if not isinstance(pt, dict):
                continue
            p_copy = dict(pt)
            part_id = str(p_copy.get("part_id", ""))
            s_rel = str(p_copy.get("step_rel_path") or f"parts/{part_id}.step")
            s_abs = (ver_dir / s_rel).resolve()
            p_copy["step_path"] = str(s_abs)
            if part_id:
                part_step_paths[part_id] = str(s_abs)
            stl_rel = p_copy.get("stl_rel_path")
            if stl_rel:
                stl_abs = (ver_dir / str(stl_rel)).resolve()
                if stl_abs.is_file():
                    p_copy["stl_path"] = str(stl_abs)
                    if part_id:
                        part_stl_paths[part_id] = str(stl_abs)
            enriched_parts.append(p_copy)
        manifest_enriched = dict(manifest)
        manifest_enriched["parts"] = enriched_parts

        # Discover screenshots from comments.json + screenshots/*.json on disk
        shot_by_id: Dict[str, Dict[str, Any]] = {}
        for s in cdoc.get("screenshots", []):
            s_en = self._enrich_screenshot_record(s, screenshots_dir)
            sid = str(s_en.get("screenshot_id") or "")
            if sid:
                shot_by_id[sid] = s_en
        if screenshots_dir.is_dir():
            for meta_file in sorted(screenshots_dir.glob("*.json")):
                try:
                    disk_meta = json.loads(meta_file.read_text(encoding="utf-8"))
                    if isinstance(disk_meta, dict):
                        s_en = self._enrich_screenshot_record(disk_meta, screenshots_dir)
                        sid = str(s_en.get("screenshot_id") or meta_file.stem)
                        s_en["screenshot_id"] = sid
                        shot_by_id.setdefault(sid, s_en)
                except (OSError, json.JSONDecodeError):
                    continue
        screenshots = list(shot_by_id.values())

        enriched_comments: List[Dict[str, Any]] = []
        for c in cdoc.get("comments", []):
            c_copy = dict(c)
            c_copy.setdefault("project_id", pid)
            c_copy.setdefault("version", ver)
            sid = str(c_copy.get("screenshot_id") or "")
            if sid and sid in shot_by_id:
                c_copy.setdefault("annotated_png_path", shot_by_id[sid].get("annotated_png_path", ""))
                c_copy.setdefault("raw_png_path", shot_by_id[sid].get("raw_png_path", ""))
            elif c_copy.get("annotated_png_path") or c_copy.get("raw_png_path"):
                c_copy = self._enrich_screenshot_record(c_copy, screenshots_dir)
            enriched_comments.append(c_copy)

        annotated_paths = [
            str(s["annotated_png_path"])
            for s in screenshots
            if s.get("annotated_png_path")
        ]
        raw_paths = [
            str(s["raw_png_path"])
            for s in screenshots
            if s.get("raw_png_path")
        ]

        paths_bundle = {
            "version_dir": str(ver_dir),
            "manifest_json_path": str(manifest_path),
            "recipe_json_path": str(recipe_path),
            "audit_json_path": str(audit_path),
            "comments_json_path": str(comments_path),
            "parts_dir": str(parts_dir),
            "screenshots_dir": str(screenshots_dir),
            "part_step_paths": part_step_paths,
            "part_stl_paths": part_stl_paths,
            "screenshot_annotated_png_paths": annotated_paths,
            "screenshot_raw_png_paths": raw_paths,
        }

        return {
            "project_id": pid,
            "version": ver,
            "version_dir": str(ver_dir),
            "manifest_path": str(manifest_path),
            "recipe_path": str(recipe_path),
            "audit_path": str(audit_path),
            "comments_path": str(comments_path),
            "parts_dir": str(parts_dir),
            "screenshots_dir": str(screenshots_dir),
            "paths": paths_bundle,
            "manifest": manifest_enriched,
            "recipe": recipe,
            "audit": audit,
            "parts": enriched_parts,
            "comments": enriched_comments,
            "screenshots": screenshots,
        }

    def resolve_part_step_path(
        self,
        project_id: str,
        version: Optional[str] = None,
        part_id: Optional[str] = None,
    ) -> Tuple[str, str, Path]:
        detail = self.get_version_detail(project_id, version)
        ver = detail["version"]
        parts = detail["parts"]
        if not parts:
            raise FileNotFoundError(f"No parts registered in {project_id}@{ver}")
        chosen_part: Optional[Dict[str, Any]] = None
        if part_id:
            req_pid = validate_identifier(part_id, "part_id")
            for pt in parts:
                if pt.get("part_id") == req_pid:
                    chosen_part = pt
                    break
            if chosen_part is None:
                raise FileNotFoundError(
                    f"Part '{req_pid}' not found in {project_id}@{ver}"
                )
        else:
            chosen_part = parts[0]
        step_path = Path(str(chosen_part["step_path"])).resolve()
        if not step_path.is_file():
            raise FileNotFoundError(f"Part STEP file missing on disk: {step_path}")
        return ver, str(chosen_part["part_id"]), step_path

    # ------------------------------------------------------------------
    # Comments CRUD & Screenshot Linking
    # ------------------------------------------------------------------

    def _read_legacy_comments(self) -> List[Dict[str, Any]]:
        if not self.legacy_comments_file.is_file():
            return []
        try:
            raw = json.loads(self.legacy_comments_file.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                return [x for x in raw if isinstance(x, dict)]
            if isinstance(raw, dict) and isinstance(raw.get("comments"), list):
                return [x for x in raw["comments"] if isinstance(x, dict)]
        except (OSError, json.JSONDecodeError):
            pass
        return []

    def _write_legacy_comments(self, items: List[Dict[str, Any]]) -> None:
        _atomic_write_json(self.legacy_comments_file, items)

    def list_comments(
        self,
        *,
        project_id: Optional[str] = None,
        version: Optional[str] = None,
        model: Optional[str] = None,
        part_id: Optional[str] = None,
        target_type: Optional[str] = None,
    ) -> Dict[str, Any]:
        pid_clean = str(project_id or "").strip()
        if pid_clean and pid_clean != "__legacy__":
            detail = self.get_version_detail(pid_clean, version)
            comments = list(detail["comments"])
            screenshots = list(detail["screenshots"])
            if part_id:
                p_str = str(part_id).strip()
                comments = [c for c in comments if str(c.get("part_id", "")) == p_str]
                screenshots = [
                    s for s in screenshots
                    if not s.get("part_id") or str(s.get("part_id", "")) == p_str
                ]
            if target_type:
                tt = str(target_type).strip().lower()
                comments = [c for c in comments if str(c.get("target_type", "")).lower() == tt]
            return {
                "project_id": detail["project_id"],
                "version": detail["version"],
                "comments": comments,
                "count": len(comments),
                "screenshots": screenshots,
                "screenshot_count": len(screenshots),
                "storage_path": detail["comments_path"],
            }

        # Legacy mode (`runs/viewer_comments.json`)
        with self._lock:
            items = self._read_legacy_comments()
        if model:
            m_str = str(model).strip()
            m_base = Path(m_str).name
            items = [
                c
                for c in items
                if str(c.get("model", "")) == m_str
                or Path(str(c.get("model", ""))).name == m_base
            ]
        if part_id:
            p_str = str(part_id).strip()
            items = [c for c in items if str(c.get("part_id", "")) == p_str]
        if target_type:
            tt = str(target_type).strip().lower()
            items = [c for c in items if str(c.get("target_type", "")).lower() == tt]

        screenshots = [
            {
                "screenshot_id": c.get("screenshot_id", c.get("id", "")),
                "annotated_png_path": c.get("annotated_png_path", ""),
                "raw_png_path": c.get("raw_png_path", ""),
                "metadata_json_path": c.get("metadata_json_path", ""),
                "note": c.get("text", ""),
                "camera": c.get("camera"),
                "created_at": c.get("created_at", ""),
            }
            for c in items
            if c.get("annotated_png_path")
        ]
        return {
            "project_id": None,
            "version": None,
            "comments": items,
            "count": len(items),
            "screenshots": screenshots,
            "screenshot_count": len(screenshots),
            "storage_path": str(self.legacy_comments_file.resolve()),
        }

    def add_comment(
        self,
        *,
        target_type: str,
        target_id: int,
        point: List[float],
        normal: List[float],
        text: str,
        project_id: Optional[str] = None,
        version: Optional[str] = None,
        part_id: Optional[str] = None,
        model: Optional[str] = None,
        extra: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        ttype = str(target_type or "").strip().lower()
        if ttype not in {"face", "edge", "screenshot"}:
            raise ValueError(f"Unsupported target_type: {target_type!r}")
        tid = int(target_id)
        if ttype in {"face", "edge"} and tid < 0:
            raise ValueError("target_id must be >= 0 for face/edge comments")
        clean_text = str(text or "").strip()
        if not clean_text and ttype in {"face", "edge"}:
            raise ValueError("Comment text must not be empty")
        if not isinstance(point, list) or len(point) != 3:
            raise ValueError("point must be a 3-element list")
        if not isinstance(normal, list) or len(normal) != 3:
            normal = [0.0, 0.0, 1.0]

        now_iso = utc_now_iso()
        pid_clean = str(project_id or "").strip()

        if pid_clean and pid_clean != "__legacy__":
            pid = validate_identifier(pid_clean, "project_id")
            lock_file = self.projects_root / pid / ".comments.lock"
            with self._project_flock(lock_file):
                ver = self.resolve_version(pid, version)
                detail = self.get_version_detail(pid, ver)
                valid_parts = [str(p["part_id"]) for p in detail["parts"]]
                resolved_part_id = str(part_id or "").strip()
                if resolved_part_id:
                    resolved_part_id = validate_identifier(resolved_part_id, "part_id")
                    if valid_parts and resolved_part_id not in valid_parts:
                        raise ValueError(
                            f"Unknown part_id '{resolved_part_id}' for {pid}@{ver} (valid: {valid_parts})"
                        )
                elif ttype in {"face", "edge"} and valid_parts:
                    resolved_part_id = valid_parts[0]

                entry: Dict[str, Any] = {
                    "id": uuid.uuid4().hex[:12],
                    "project_id": pid,
                    "version": ver,
                    "part_id": resolved_part_id,
                    "target_type": ttype,
                    "target_id": tid,
                    "point": [float(point[0]), float(point[1]), float(point[2])],
                    "normal": [float(normal[0]), float(normal[1]), float(normal[2])],
                    "text": clean_text,
                    "created_at": now_iso,
                }
                if model:
                    entry["model"] = str(model).strip()
                if extra:
                    entry.update(extra)

                comments_path = Path(detail["comments_path"])
                cdoc = self._read_version_comments_doc(comments_path, pid, ver)
                cdoc["comments"].append(entry)
                _atomic_write_json(comments_path, cdoc)
                return entry

        # Legacy comment storage (`runs/viewer_comments.json`)
        model_str = str(model or "").strip()
        if not model_str:
            raise ValueError("Either project_id or model is required")
        entry = {
            "id": uuid.uuid4().hex[:12],
            "model": model_str,
            "part_id": str(part_id or "main").strip(),
            "target_type": ttype,
            "target_id": tid,
            "point": [float(point[0]), float(point[1]), float(point[2])],
            "normal": [float(normal[0]), float(normal[1]), float(normal[2])],
            "text": clean_text,
            "created_at": now_iso,
        }
        if extra:
            entry.update(extra)
        lock_file = self.runs_dir / ".legacy_comments.lock"
        with self._project_flock(lock_file):
            items = self._read_legacy_comments()
            items.append(entry)
            self._write_legacy_comments(items)
        return entry

    def _iter_all_version_comment_files(self) -> Iterator[Tuple[str, str, Path]]:
        if not self.projects_root.is_dir():
            return
        for pdir in sorted(self.projects_root.iterdir()):
            if not pdir.is_dir() or pdir.name.startswith("."):
                continue
            vdir = pdir / "versions"
            for tag in self._list_version_tags_in(vdir):
                cpath = vdir / tag / "comments.json"
                if cpath.is_file():
                    yield pdir.name, tag, cpath

    def update_comment(
        self,
        comment_id: str,
        text: str,
        *,
        project_id: Optional[str] = None,
        version: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        cid = str(comment_id or "").strip()
        clean_text = str(text or "").strip()
        if not cid or not clean_text:
            raise ValueError("comment_id and non-empty text are required")
        now_iso = utc_now_iso()

        pid_clean = str(project_id or "").strip()
        if pid_clean and pid_clean != "__legacy__":
            pid = validate_identifier(pid_clean, "project_id")
            lock_file = self.projects_root / pid / ".comments.lock"
            with self._project_flock(lock_file):
                ver = self.resolve_version(pid, version)
                cpath = self.projects_root / pid / "versions" / ver / "comments.json"
                cdoc = self._read_version_comments_doc(cpath, pid, ver)
                for c in cdoc["comments"]:
                    if str(c.get("id", "")) == cid:
                        c["text"] = clean_text
                        c["updated_at"] = now_iso
                        _atomic_write_json(cpath, cdoc)
                        return dict(c)
            return None

        # Search versioned project comments first if project_id was not specified
        for pid, ver, cpath in self._iter_all_version_comment_files():
            lock_file = self.projects_root / pid / ".comments.lock"
            with self._project_flock(lock_file):
                cdoc = self._read_version_comments_doc(cpath, pid, ver)
                for c in cdoc["comments"]:
                    if str(c.get("id", "")) == cid:
                        c["text"] = clean_text
                        c["updated_at"] = now_iso
                        _atomic_write_json(cpath, cdoc)
                        return dict(c)

        # Fallback to legacy `runs/viewer_comments.json`
        lock_file = self.runs_dir / ".legacy_comments.lock"
        with self._project_flock(lock_file):
            items = self._read_legacy_comments()
            for c in items:
                if str(c.get("id", "")) == cid:
                    c["text"] = clean_text
                    c["updated_at"] = now_iso
                    self._write_legacy_comments(items)
                    return dict(c)
        return None

    def delete_comment(
        self,
        comment_id: str,
        *,
        project_id: Optional[str] = None,
        version: Optional[str] = None,
    ) -> bool:
        cid = str(comment_id or "").strip()
        if not cid:
            return False

        pid_clean = str(project_id or "").strip()
        if pid_clean and pid_clean != "__legacy__":
            pid = validate_identifier(pid_clean, "project_id")
            lock_file = self.projects_root / pid / ".comments.lock"
            with self._project_flock(lock_file):
                ver = self.resolve_version(pid, version)
                cpath = self.projects_root / pid / "versions" / ver / "comments.json"
                cdoc = self._read_version_comments_doc(cpath, pid, ver)
                before = len(cdoc["comments"])
                cdoc["comments"] = [c for c in cdoc["comments"] if str(c.get("id", "")) != cid]
                if len(cdoc["comments"]) < before:
                    _atomic_write_json(cpath, cdoc)
                    return True
            return False

        for pid, ver, cpath in self._iter_all_version_comment_files():
            lock_file = self.projects_root / pid / ".comments.lock"
            with self._project_flock(lock_file):
                cdoc = self._read_version_comments_doc(cpath, pid, ver)
                before = len(cdoc["comments"])
                cdoc["comments"] = [c for c in cdoc["comments"] if str(c.get("id", "")) != cid]
                if len(cdoc["comments"]) < before:
                    _atomic_write_json(cpath, cdoc)
                    return True

        lock_file = self.runs_dir / ".legacy_comments.lock"
        with self._project_flock(lock_file):
            items = self._read_legacy_comments()
            kept = [c for c in items if str(c.get("id", "")) != cid]
            if len(kept) < len(items):
                self._write_legacy_comments(kept)
                return True
        return False

    def save_screenshot(
        self,
        *,
        annotated_png: bytes | str,
        raw_png: Optional[bytes | str] = None,
        project_id: Optional[str] = None,
        version: Optional[str] = None,
        model: Optional[str] = None,
        part_id: Optional[str] = None,
        note: str = "",
        camera: Optional[Dict[str, Any]] = None,
        strokes: Optional[List[Dict[str, Any]]] = None,
    ) -> Dict[str, Any]:
        """Persist annotated PNG, raw PNG, and metadata JSON, and link into comments.json."""
        ann_bytes = decode_png_payload(annotated_png)
        raw_bytes = decode_png_payload(raw_png) if raw_png is not None else ann_bytes
        now_iso = utc_now_iso()
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        shot_id = f"shot_{stamp}_{uuid.uuid4().hex[:8]}"
        clean_note = str(note or "").strip()
        pid_clean = str(project_id or "").strip()

        if pid_clean and pid_clean != "__legacy__":
            pid = validate_identifier(pid_clean, "project_id")
            lock_file = self.projects_root / pid / ".comments.lock"
            with self._project_flock(lock_file):
                ver = self.resolve_version(pid, version)
                ver_dir = (self.projects_root / pid / "versions" / ver).resolve()
                screenshots_dir = (ver_dir / "screenshots").resolve()
                screenshots_dir.mkdir(parents=True, exist_ok=True)

                ann_path = (screenshots_dir / f"{shot_id}_annotated.png").resolve()
                raw_path = (screenshots_dir / f"{shot_id}_raw.png").resolve()
                meta_path = (screenshots_dir / f"{shot_id}.json").resolve()

                ann_path.write_bytes(ann_bytes)
                raw_path.write_bytes(raw_bytes)

                resolved_part_id = str(part_id or "").strip()
                shot_meta: Dict[str, Any] = {
                    "screenshot_id": shot_id,
                    "project_id": pid,
                    "version": ver,
                    "part_id": resolved_part_id,
                    "note": clean_note,
                    "camera": camera or {},
                    "stroke_count": len(strokes) if isinstance(strokes, list) else 0,
                    "strokes": strokes if isinstance(strokes, list) else [],
                    "annotated_png_path": str(ann_path),
                    "raw_png_path": str(raw_path),
                    "metadata_json_path": str(meta_path),
                    "created_at": now_iso,
                }
                _atomic_write_json(meta_path, shot_meta)

                comment_entry: Dict[str, Any] = {
                    "id": uuid.uuid4().hex[:12],
                    "project_id": pid,
                    "version": ver,
                    "part_id": resolved_part_id,
                    "target_type": "screenshot",
                    "target_id": -1,
                    "point": [0.0, 0.0, 0.0],
                    "normal": [0.0, 0.0, 1.0],
                    "text": clean_note or "(screenshot annotation)",
                    "screenshot_id": shot_id,
                    "annotated_png_path": str(ann_path),
                    "raw_png_path": str(raw_path),
                    "metadata_json_path": str(meta_path),
                    "camera": camera or {},
                    "created_at": now_iso,
                }

                cpath = ver_dir / "comments.json"
                cdoc = self._read_version_comments_doc(cpath, pid, ver)
                cdoc["screenshots"].append(shot_meta)
                cdoc["comments"].append(comment_entry)
                _atomic_write_json(cpath, cdoc)

                return {
                    "ok": True,
                    "screenshot_id": shot_id,
                    "project_id": pid,
                    "version": ver,
                    "annotated_png_path": str(ann_path),
                    "raw_png_path": str(raw_path),
                    "metadata_json_path": str(meta_path),
                    "screenshot": shot_meta,
                    "comment": comment_entry,
                }

        # Legacy model screenshot fallback
        model_str = str(model or "legacy").strip()
        slug = re.sub(r"[^A-Za-z0-9._-]+", "_", Path(model_str).stem or "legacy").strip("._") or "legacy"
        screenshots_dir = (self.legacy_screenshots_root / slug).resolve()
        screenshots_dir.mkdir(parents=True, exist_ok=True)

        ann_path = (screenshots_dir / f"{shot_id}_annotated.png").resolve()
        raw_path = (screenshots_dir / f"{shot_id}_raw.png").resolve()
        meta_path = (screenshots_dir / f"{shot_id}.json").resolve()

        ann_path.write_bytes(ann_bytes)
        raw_path.write_bytes(raw_bytes)

        shot_meta = {
            "screenshot_id": shot_id,
            "project_id": None,
            "version": None,
            "model": model_str,
            "part_id": str(part_id or "main").strip(),
            "note": clean_note,
            "camera": camera or {},
            "stroke_count": len(strokes) if isinstance(strokes, list) else 0,
            "strokes": strokes if isinstance(strokes, list) else [],
            "annotated_png_path": str(ann_path),
            "raw_png_path": str(raw_path),
            "metadata_json_path": str(meta_path),
            "created_at": now_iso,
        }
        _atomic_write_json(meta_path, shot_meta)

        comment_entry = {
            "id": uuid.uuid4().hex[:12],
            "model": model_str,
            "part_id": str(part_id or "main").strip(),
            "target_type": "screenshot",
            "target_id": -1,
            "point": [0.0, 0.0, 0.0],
            "normal": [0.0, 0.0, 1.0],
            "text": clean_note or "(screenshot annotation)",
            "screenshot_id": shot_id,
            "annotated_png_path": str(ann_path),
            "raw_png_path": str(raw_path),
            "metadata_json_path": str(meta_path),
            "camera": camera or {},
            "created_at": now_iso,
        }
        lock_file = self.runs_dir / ".legacy_comments.lock"
        with self._project_flock(lock_file):
            items = self._read_legacy_comments()
            items.append(comment_entry)
            self._write_legacy_comments(items)

        return {
            "ok": True,
            "screenshot_id": shot_id,
            "project_id": None,
            "version": None,
            "model": model_str,
            "annotated_png_path": str(ann_path),
            "raw_png_path": str(raw_path),
            "metadata_json_path": str(meta_path),
            "screenshot": shot_meta,
            "comment": comment_entry,
        }
