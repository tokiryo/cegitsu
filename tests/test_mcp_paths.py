import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from cegitsu import client, mcp_server
from cegitsu.binary_manager import find_existing_binary


class McpPathsTest(unittest.TestCase):
    def test_runs_directory_precedence(self):
        with tempfile.TemporaryDirectory() as home, patch.dict(os.environ, HOME=home):
            for current, legacy, expected in [
                (None, None, Path.home() / ".cegitsu" / "runs"),
                (None, "legacy", Path("legacy")),
                ("current", None, Path("current")),
                ("current", "legacy", Path("current")),
            ]:
                with self.subTest(current=current, legacy=legacy):
                    for key, value in (("CEGITSU_RUNS_DIR", current), ("CEGIS_RUNS_DIR", legacy)):
                        if value is None:
                            os.environ.pop(key, None)
                        else:
                            os.environ[key] = value
                    self.assertEqual(mcp_server.get_runs_dir(), expected.resolve())

    @unittest.skipUnless(find_existing_binary(), "Run python -m cegitsu install first")
    def test_read_only_tools_on_box(self):
        with tempfile.TemporaryDirectory() as tmp:
            box = Path(tmp) / "box.step"
            recipe = {"steps": [
                {"cmd": "extrude", "out": "a", "distance_mm": 5,
                 "profile": {"outer": [[0, 0], [10, 0], [10, 10], [0, 10]]}},
                {"cmd": "save_step", "handle": "a", "path": str(box)},
            ]}
            client.run_recipe(recipe, out_dir=tmp, raise_on_error=True)
            for name, expected in [
                ("select_entities", {"matched_count": 6}),
                ("diagnose_brep", {"faces": 6, "edges": 12, "vertices": 8}),
            ]:
                with self.subTest(name=name):
                    response = mcp_server.handle_rpc({
                        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                        "params": {"name": name, "arguments": {"step_path": str(box)}},
                    })["result"]
                    report = json.loads(response["content"][0]["text"])
                    self.assertFalse(response["isError"], report)
                    for key, value in expected.items():
                        self.assertEqual(report[key], value)
