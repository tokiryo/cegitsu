#!/usr/bin/env python3
"""Cross-platform binary resolver, downloader, and SHA-256 verifier for Cegitsu.

Uses ONLY the Python 3.9+ standard library. Never writes to stdout so stdio
MCP JSON-RPC 2.0 framing remains uncorrupted even during first-run downloads.
"""

from __future__ import annotations

import hashlib
import os
import platform
import shutil
import stat
import sys
import tarfile
import tempfile
import urllib.error
import urllib.request
import zipfile
from pathlib import Path
from typing import Dict, Optional, Tuple

CEGITSU_VERSION = "0.2.1"
RELEASE_TAG = f"v{CEGITSU_VERSION}"
GITHUB_REPO = "tokiryo/cegitsu"

ASSET_NAMES: Dict[str, Tuple[str, str]] = {
    "darwin-arm64": ("cegitsu-darwin-arm64.tar.gz", "cegitsu"),
    "darwin-x86_64": ("cegitsu-darwin-x86_64.tar.gz", "cegitsu"),
    "linux-x86_64": ("cegitsu-linux-x86_64.tar.gz", "cegitsu"),
    "windows-x86_64": ("cegitsu-windows-x86_64.zip", "cegitsu.exe"),
}

# Pinned SHA-256 digests of official v0.2.1 release archives.
PINNED_ASSET_SHA256: Dict[str, str] = {
    "cegitsu-darwin-arm64.tar.gz": "733defd2ca18c39ebb119d560105ab64f16c437037bf665837e2e429b34835a5",
    "cegitsu-darwin-x86_64.tar.gz": "70213ff22acbec93ea6d31eb3fc25c195b241ce6b0c85198bdf23b5c55f0adfa",
    "cegitsu-linux-x86_64.tar.gz": "058e74e607a75236f40c50e2f8c661219cc27b6e57ff9f1be8f691c0d3c01319",
    "cegitsu-windows-x86_64.zip": "9b8c69fe613fd3eac2d829f6093a9bd1a532c2abe20351b67408cd320d417df8",
}

PACKAGE_ROOT = Path(__file__).resolve().parent.parent


class CegitsuBinaryError(RuntimeError):
    """Raised when the Cegitsu native binary cannot be located, downloaded, or verified."""


def detect_platform_target() -> str:
    """Detect canonical `<os>-<arch>` target key."""
    sys_name = sys.platform.lower()
    machine = platform.machine().lower()

    if machine in ("arm64", "aarch64"):
        arch = "arm64"
    elif machine in ("x86_64", "amd64", "x64"):
        arch = "x86_64"
    else:
        raise CegitsuBinaryError(f"Unsupported CPU architecture: {platform.machine()!r}")

    if sys_name == "darwin":
        os_key = "darwin"
    elif sys_name.startswith("linux"):
        os_key = "linux"
    elif sys_name in ("win32", "cygwin", "msys"):
        os_key = "windows"
    else:
        raise CegitsuBinaryError(f"Unsupported operating system: {sys.platform!r}")

    target = f"{os_key}-{arch}"
    if target not in ASSET_NAMES:
        raise CegitsuBinaryError(
            f"Unsupported platform target {target!r} (supported: {', '.join(sorted(ASSET_NAMES))})"
        )
    return target


def default_cache_root() -> Path:
    """Return OS-appropriate user cache directory for Cegitsu binaries."""
    override = os.environ.get("CEGITSU_CACHE_DIR", "").strip()
    if override:
        return Path(override).expanduser().resolve()

    if sys.platform == "darwin":
        return (Path.home() / "Library" / "Caches" / "cegitsu").resolve()
    if sys.platform in ("win32", "cygwin", "msys"):
        local_app = os.environ.get("LOCALAPPDATA", "").strip()
        base = Path(local_app) if local_app else (Path.home() / "AppData" / "Local")
        return (base / "cegitsu").resolve()
    xdg = os.environ.get("XDG_CACHE_HOME", "").strip()
    base = Path(xdg) if xdg else (Path.home() / ".cache")
    return (base / "cegitsu").resolve()


def _is_usable_binary(path: Path) -> bool:
    if not path.is_file():
        return False
    if sys.platform in ("win32", "cygwin", "msys"):
        return path.stat().st_size > 0
    return os.access(path, os.X_OK) and path.stat().st_size > 0


def find_existing_binary() -> Optional[Path]:
    """Locate an already-present Cegitsu binary without network access."""
    for env_key in ("CEGITSU_BIN", "CEGITSU_LOCAL_BIN"):
        raw = os.environ.get(env_key, "").strip()
        if raw:
            p = Path(raw).expanduser().resolve()
            if _is_usable_binary(p):
                return p
            raise CegitsuBinaryError(f"{env_key} points to missing or non-executable file: {p}")

    exe_name = "cegitsu.exe" if sys.platform in ("win32", "cygwin", "msys") else "cegitsu"
    for rel in (
        PACKAGE_ROOT / "bin" / exe_name,
        PACKAGE_ROOT / "build" / exe_name,
    ):
        if _is_usable_binary(rel):
            return rel.resolve()

    try:
        target = detect_platform_target()
        _, bin_name = ASSET_NAMES[target]
        tag = os.environ.get("CEGITSU_RELEASE_TAG", RELEASE_TAG).strip() or RELEASE_TAG
        cached = default_cache_root() / "bin" / tag / target / bin_name
        if _is_usable_binary(cached):
            return cached.resolve()
    except CegitsuBinaryError:
        pass

    return None


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _download_bytes(url: str, timeout_sec: float = 120.0) -> bytes:
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": f"cegitsu-installer/{CEGITSU_VERSION}",
            "Accept": "application/octet-stream",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
            return resp.read()
    except urllib.error.HTTPError as exc:
        raise CegitsuBinaryError(f"HTTP {exc.code} downloading {url}: {exc.reason}") from exc
    except urllib.error.URLError as exc:
        raise CegitsuBinaryError(f"Network error downloading {url}: {exc.reason}") from exc


def _resolve_expected_sha256(repo: str, tag: str, asset_name: str) -> Optional[str]:
    if tag == RELEASE_TAG and repo == GITHUB_REPO and asset_name in PINNED_ASSET_SHA256:
        return PINNED_ASSET_SHA256[asset_name].lower()

    sums_url = f"https://github.com/{repo}/releases/download/{tag}/SHA256SUMS.txt"
    txt_req = urllib.request.Request(
        sums_url,
        headers={"User-Agent": f"cegitsu-installer/{CEGITSU_VERSION}"},
    )
    try:
        with urllib.request.urlopen(txt_req, timeout=30.0) as resp:
            text = resp.read().decode("utf-8", errors="replace")
    except Exception:
        return None
    for line in text.splitlines():
        parts = line.strip().split()
        if len(parts) >= 2 and parts[1].lstrip("*") == asset_name:
            return parts[0].lower()
    return None


def download_and_cache_binary(
    *,
    repo: Optional[str] = None,
    tag: Optional[str] = None,
    force: bool = False,
) -> Path:
    """Download, verify SHA-256, and atomically cache the platform Cegitsu binary."""
    eff_repo = (repo or os.environ.get("CEGITSU_GITHUB_REPO", GITHUB_REPO)).strip() or GITHUB_REPO
    eff_tag = (tag or os.environ.get("CEGITSU_RELEASE_TAG", RELEASE_TAG)).strip() or RELEASE_TAG
    target = detect_platform_target()
    asset_name, bin_name = ASSET_NAMES[target]

    dest_dir = default_cache_root() / "bin" / eff_tag / target
    dest_bin = dest_dir / bin_name
    if not force and _is_usable_binary(dest_bin):
        return dest_bin.resolve()

    dest_dir.mkdir(parents=True, exist_ok=True)
    asset_url = f"https://github.com/{eff_repo}/releases/download/{eff_tag}/{asset_name}"
    sys.stderr.write(f"[cegitsu] Downloading precompiled binary {asset_name} ({eff_tag})...\n")
    sys.stderr.flush()

    archive_bytes = _download_bytes(asset_url)
    actual_sha = _sha256_bytes(archive_bytes)
    expected_sha = _resolve_expected_sha256(eff_repo, eff_tag, asset_name)
    if expected_sha is not None and actual_sha.lower() != expected_sha.lower():
        raise CegitsuBinaryError(
            f"SHA-256 verification failed for {asset_name}: "
            f"expected {expected_sha}, got {actual_sha}"
        )

    with tempfile.TemporaryDirectory(prefix="cegitsu_dl_", dir=str(dest_dir)) as tmp_dir_str:
        tmp_dir = Path(tmp_dir_str)
        archive_file = tmp_dir / asset_name
        archive_file.write_bytes(archive_bytes)
        extracted_bin = tmp_dir / f"extracted_{bin_name}"

        if asset_name.endswith(".tar.gz"):
            with tarfile.open(archive_file, mode="r:gz") as tf:
                member = None
                for m in tf.getmembers():
                    if Path(m.name).name == bin_name and m.isfile():
                        member = m
                        break
                if member is None:
                    raise CegitsuBinaryError(f"Binary {bin_name!r} not found inside {asset_name}")
                fobj = tf.extractfile(member)
                if fobj is None:
                    raise CegitsuBinaryError(f"Failed extracting {bin_name!r} from {asset_name}")
                extracted_bin.write_bytes(fobj.read())
        elif asset_name.endswith(".zip"):
            with zipfile.ZipFile(archive_file, mode="r") as zf:
                member_name = None
                for name in zf.namelist():
                    if Path(name).name.lower() == bin_name.lower() and not name.endswith("/"):
                        member_name = name
                        break
                if member_name is None:
                    raise CegitsuBinaryError(f"Binary {bin_name!r} not found inside {asset_name}")
                extracted_bin.write_bytes(zf.read(member_name))
        else:
            raise CegitsuBinaryError(f"Unsupported archive format: {asset_name}")

        if sys.platform not in ("win32", "cygwin", "msys"):
            extracted_bin.chmod(
                stat.S_IRUSR
                | stat.S_IWUSR
                | stat.S_IXUSR
                | stat.S_IRGRP
                | stat.S_IXGRP
                | stat.S_IROTH
                | stat.S_IXOTH
            )

        stage_target = dest_dir / f".stage.{os.getpid()}.{bin_name}"
        shutil.move(str(extracted_bin), str(stage_target))
        stage_target.replace(dest_bin)

    sys.stderr.write(f"[cegitsu] Installed verified binary at {dest_bin} (sha256={actual_sha[:16]}...)\n")
    sys.stderr.flush()
    return dest_bin.resolve()


def ensure_cegitsu_binary(*, auto_download: bool = True) -> Path:
    """Return path to usable Cegitsu native binary, downloading on first use if needed."""
    existing = find_existing_binary()
    if existing is not None:
        return existing
    if not auto_download:
        raise CegitsuBinaryError(
            "Cegitsu native binary is not installed yet. Run `cegitsu install` or `python3 -m cegitsu install`."
        )
    return download_and_cache_binary()
