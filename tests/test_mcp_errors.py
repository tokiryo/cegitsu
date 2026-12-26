import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from cegitsu import mcp_server
from cegitsu.binary_manager import find_existing_binary


def call_tool(name, **arguments):
    result = mcp_server.handle_rpc({
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": {"name": name, "arguments": arguments},
    })["result"]
    return result["isError"], json.loads(result["content"][0]["text"])


class ToolErrorTest(unittest.TestCase):
    @unittest.skipUnless(find_existing_binary(), "Run python -m cegitsu install first")
    def test_recipe_failure_preserves_report(self):
        with tempfile.TemporaryDirectory() as tmp:
            extrude = {"cmd": "extrude", "out": "a", "distance_mm": 5,
                       "profile": {"outer": [[0, 0], [10, 0], [10, 10], [0, 10]]}}
            missing = {"cmd": "load_step", "path": str(Path(tmp) / "missing.step")}
            for step, failed in [(extrude, False), (missing, True)]:
                with self.subTest(cmd=step["cmd"]):
                    error, report = call_tool("run_recipe", recipe={"steps": [step]}, out_dir=tmp)
                    self.assertIs(report["ok"], not failed)
                    self.assertEqual(report["return_code"], 1 if failed else 0)
                    self.assertEqual(report["steps_completed"], 0 if failed else 1)
                    if failed:
                        self.assertIn("missing.step", report["steps"][0]["error"])
                    self.assertIs(error, failed)

    def test_diagnostic_alone_is_not_a_tool_error(self):
        with patch.dict(mcp_server.TOOL_HANDLERS, {"inspect_brep": lambda args: {"oracle_passed": False}}):
            error, report = call_tool("inspect_brep")
            self.assertFalse(report["strict_passed"])
            self.assertFalse(error)
