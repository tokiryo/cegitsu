import json
import subprocess
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

from cegitsu import mcp_server as server


class ToleranceTest(unittest.TestCase):
    def test_interleaved_tool_calls_keep_their_cli_arguments(self):
        strict_started = threading.Event()
        tolerant_started = threading.Event()
        strict_finished = threading.Event()

        def inspect(args):
            if args["tolerance_mode"] == "strict":
                strict_started.set()
                self.assertTrue(tolerant_started.wait(5))
            else:
                tolerant_started.set()
                self.assertTrue(strict_finished.wait(5))
            return server.tool_inspect_brep(args)

        def call(mode):
            result = server.handle_rpc({
                "jsonrpc": "2.0", "id": mode, "method": "tools/call",
                "params": {"name": "inspect_brep", "arguments": {
                    "tolerance_mode": mode, "step_path": __file__,
                }},
            })["result"]
            self.assertFalse(result["isError"], result)
            return json.loads(result["content"][0]["text"])

        def record(cmd, **kwargs):
            return subprocess.CompletedProcess(cmd, 0, json.dumps({"argv": cmd}), "")

        runner = server.CegitsuRunner()
        with patch.object(server, "RUNNER", runner), \
                patch.dict(server.TOOL_HANDLERS, {"inspect_brep": inspect}), \
                patch.object(server, "resolve_active_local_bin", return_value="cegitsu"), \
                patch.object(subprocess, "run", record), ThreadPoolExecutor(2) as pool:
            strict = pool.submit(call, "strict")
            self.assertTrue(strict_started.wait(5))
            tolerant = pool.submit(call, "tolerant")
            try:
                first = strict.result(timeout=6)
            finally:
                strict_finished.set()
            second = tolerant.result(timeout=6)
            for mode, result in [("strict", first), ("tolerant", second)]:
                argv = result["argv"]
                self.assertEqual(argv[argv.index("--tolerance-mode") + 1], mode)
                self.assertEqual(float(argv[argv.index("--sync-tol-mm") + 1]),
                                 result["requested_sync_tol_mm"])
            self.assertEqual(runner.run_cli("probe", [], {}, {})[1]["argv"], ["cegitsu", "probe"])

    def test_nested_exception_restores_previous_scope(self):
        runner = server.CegitsuRunner()
        with runner.tolerance_scope("strict", 1e-6):
            with self.assertRaises(RuntimeError), runner.tolerance_scope("tolerant", 1e-3):
                raise RuntimeError
            self.assertIn("strict", runner._active_tol_flags.get())
        self.assertEqual(runner._active_tol_flags.get(), ())
