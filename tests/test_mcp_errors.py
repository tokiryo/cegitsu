import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from cegitsu import mcp_server
from cegitsu.binary_manager import find_existing_binary


SQUARE = {"outer": [[0, 0], [10, 0], [10, 10], [0, 10]]}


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
            extrude = {"cmd": "extrude", "out": "a", "distance_mm": 5, "profile": SQUARE}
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

    @unittest.skipUnless(find_existing_binary(), "Run python -m cegitsu install first")
    def test_recipe_without_step_output_rejects_registry_commit(self):
        extrude = {"cmd": "extrude", "out": "a", "distance_mm": 5, "profile": SQUARE}
        with tempfile.TemporaryDirectory() as tmp:
            error, report = call_tool("run_recipe", recipe={"steps": [extrude]},
                                      out_dir=tmp, project_id="no-output")
            self.assertIs(report["ok"], True)
            self.assertIs(report["registry_committed"], False)
            self.assertIn("zero STEP output", report["commit_rejected_reason"])
            self.assertIs(error, True)

    @unittest.skipUnless(find_existing_binary(), "Run python -m cegitsu install first")
    def test_cli_rejects_oversized_fillet_and_shell(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = str(Path(tmp) / "box.step")
            error, report = call_tool("step_extrude", profile=SQUARE, distance_mm=5, out_step_path=source)
            self.assertIs(error, False, report)
            for name, args in [
                ("step_fillet", {"edges": "auto-outer-rim", "radius_mm": 100}),
                ("step_shell", {"open_faces": "bottom", "thickness_mm": 100}),
            ]:
                with self.subTest(tool=name):
                    error, report = call_tool(name, in_step_path=source,
                                              out_step_path=str(Path(tmp) / f"{name}.step"), **args)
                    self.assertNotIn("ok", report)
                    self.assertIs(report["committed"], False)
                    self.assertIs(error, True)

    def test_danger_band_only_errors_when_it_blocks_a_write(self):
        inputs = {"a_step_path": "a.step", "b_step_path": "b.step"}
        with patch.object(mcp_server.RUNNER, "run_cli", return_value=(0, {"has_danger_band": True}, "")):
            error, report = call_tool("check_danger_band", **inputs)
            self.assertIs(report["has_danger_band"], True)
            self.assertIs(error, False)
            error, report = call_tool("step_boolean", out_step_path="out.step", **inputs)
            self.assertEqual(report["status"], "DANGER_BAND_BLOCKED")
            self.assertIs(report["committed"], False)
            self.assertIs(error, True)

    def test_failed_watertight_certification_is_a_tool_error(self):
        with patch.object(mcp_server.RUNNER, "run_cli", return_value=(1, {"watertight_certified": False}, "")):
            error, report = call_tool("export_stl", step_path="in.step", out_stl_path="out.stl")
            self.assertIs(report["watertight_certified"], False)
            self.assertIs(error, True)

    def test_diagnostic_alone_is_not_a_tool_error(self):
        with patch.dict(mcp_server.TOOL_HANDLERS, {"inspect_brep": lambda args: {"oracle_passed": False}}):
            error, report = call_tool("inspect_brep")
            self.assertFalse(report["strict_passed"])
            self.assertFalse(error)
