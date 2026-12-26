import json
import tempfile
import unittest
from pathlib import Path

from cegitsu.binary_manager import find_existing_binary
from cegitsu.client import run_feature_dag


@unittest.skipUnless(find_existing_binary(), "Run python -m cegitsu install first")
class DagResultsTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def run_nodes(self, *nodes, force=False):
        return run_feature_dag({"nodes": list(nodes)}, runs_dir=self.root,
                               out_dir=self.root, force_rebuild=force)

    def test_inspections_keep_separate_results_and_shape_metadata(self):
        box = {"id": "a", "op": "extrude", "distance_mm": 5,
               "profile": {"outer": [[0, 0], [10, 0], [10, 10], [0, 10]]}}
        shape = self.run_nodes(box)["node_reports"][0]
        metadata = Path(shape["cached_step_path"]).with_name("meta.json")
        expected = json.loads(metadata.read_text())
        for op in ("mass_props", "inspect"):
            read = {"id": "x", "op": op, "handle": "@node:a"}
            for force in (True, False):
                with self.subTest(op=op, force=force):
                    report = self.run_nodes(box, read, force=force)
                    self.assertTrue(report["ok"])
                    self.assertEqual(report["dag_executed_nodes"], 2 if force else 1)
                    producer, inspection = report["node_reports"]
                    self.assertEqual(producer["cache_hit"], not force)
                    self.assertEqual(producer["executed"], force)
                    self.assertEqual(producer["cache_key"], shape["cache_key"])
                    self.assertTrue(inspection["executed"])
                    self.assertTrue(inspection["ok"])
                    self.assertTrue(inspection["oracle_passed"])
                    if op == "mass_props":
                        self.assertAlmostEqual(inspection["volume_mm3"], 500)
                    actual = json.loads(metadata.read_text())
                    for field in ("faces", "edges", "vertices", "volume_mm3", "max_sync_err_mm"):
                        self.assertEqual(actual[field], expected[field])

    def test_stop_on_error_counts_only_attempted_nodes(self):
        report = self.run_nodes(
            {"id": "a", "op": "load_step", "path": str(self.root / "missing.step")},
            {"id": "b", "op": "transform", "in": "@node:a", "translate": [1, 0, 0]},
        )
        self.assertFalse(report["ok"])
        self.assertEqual(len(report["steps"]), 1)
        self.assertEqual(report["dag_executed_nodes"], 1)
        first, skipped = report["node_reports"]
        self.assertTrue(first["executed"])
        self.assertFalse(first["ok"])
        self.assertFalse(skipped["executed"])
        self.assertFalse(skipped["cache_hit"])
