"""Cegitsu: Certified Exact B-Rep CAD Kernel & Semantic/Constraint MCP Engine."""

from __future__ import annotations

from cegitsu.binary_manager import (
    CEGITSU_VERSION,
    RELEASE_TAG,
    detect_platform_target,
    ensure_cegitsu_binary,
)

__version__ = CEGITSU_VERSION

__all__ = [
    "__version__",
    "CEGITSU_VERSION",
    "RELEASE_TAG",
    "detect_platform_target",
    "ensure_cegitsu_binary",
]
