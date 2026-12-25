#!/usr/bin/env python3
"""Unified CLI entrypoint for Cegitsu (`cegitsu` command & `python3 -m cegitsu`)."""

from __future__ import annotations

import json
import subprocess
import sys
from typing import List, Optional

from cegitsu.binary_manager import (
    CEGITSU_VERSION,
    RELEASE_TAG,
    detect_platform_target,
    download_and_cache_binary,
    ensure_cegitsu_binary,
    find_existing_binary,
)


def main(argv: Optional[List[str]] = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)

    if not args or args[0] in ("-h", "--help", "help"):
        sys.stdout.write(
            "Cegitsu — Certified Exact B-Rep CAD Kernel & Semantic/Constraint MCP Engine\n\n"
            "Usage:\n"
            "  cegitsu mcp [--http --host 127.0.0.1 --port 8983]   Start 32-tool MCP server (stdio default)\n"
            "  cegitsu install [--force]                           Download & verify precompiled native binary\n"
            "  cegitsu which                                       Print path to active native binary\n"
            "  cegitsu version                                     Print version and platform JSON\n"
            "  cegitsu <kernel-subcommand> [args...]               Run native Cegitsu kernel CLI directly\n"
            "    (e.g., export-viewer-mesh, inspect-step, step-boolean, step-fillet, step-shell, worker-stdio)\n"
        )
        return 0

    cmd = args[0]
    rest = args[1:]

    if cmd == "mcp":
        from cegitsu.mcp_server import main as mcp_main

        return mcp_main(rest)

    if cmd == "install":
        force = "--force" in rest
        bin_path = download_and_cache_binary(force=force)
        sys.stdout.write(
            json.dumps(
                {
                    "ok": True,
                    "version": CEGITSU_VERSION,
                    "release_tag": RELEASE_TAG,
                    "platform": detect_platform_target(),
                    "binary_path": str(bin_path),
                },
                ensure_ascii=False,
                indent=2,
            )
            + "\n"
        )
        return 0

    if cmd == "which":
        bin_path = ensure_cegitsu_binary(auto_download=True)
        sys.stdout.write(str(bin_path) + "\n")
        return 0

    if cmd in ("version", "--version", "-V"):
        existing = find_existing_binary()
        sys.stdout.write(
            json.dumps(
                {
                    "name": "cegitsu",
                    "version": CEGITSU_VERSION,
                    "release_tag": RELEASE_TAG,
                    "platform": detect_platform_target(),
                    "binary_installed": existing is not None,
                    "binary_path": str(existing) if existing is not None else None,
                },
                ensure_ascii=False,
                indent=2,
            )
            + "\n"
        )
        return 0

    if cmd == "cli":
        if not rest:
            sys.stderr.write("Usage: cegitsu cli <kernel-subcommand> [args...]\n")
            return 2
        bin_path = ensure_cegitsu_binary(auto_download=True)
        proc = subprocess.run([str(bin_path), *rest])
        return int(proc.returncode)

    bin_path = ensure_cegitsu_binary(auto_download=True)
    proc = subprocess.run([str(bin_path), *args])
    return int(proc.returncode)


if __name__ == "__main__":
    raise SystemExit(main())
