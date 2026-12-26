import tempfile
import unittest
from pathlib import Path

from cegitsu.binary_manager import find_existing_binary
from cegitsu.client import run_feature_dag


@unittest.skipUnless(find_existing_binary(), "Run python -m cegitsu install first")
class DagRegistryTest(unittest.TestCase):
    def test_commit_only_user_outputs_on_build_and_cache_hit(self):
        dag = {
            "nodes": [{"id": "a", "op": "extrude", "distance_mm": 5,
                       "profile": {"outer": [[0, 0], [10, 0], [10, 10], [0, 10]]}}],
            "outputs": [{"node": "a", "path": "box.step", "part_id": "box"}],
        }
        with tempfile.TemporaryDirectory() as tmp:
            versions = set()
            for hits in (0, 1):
                result = run_feature_dag(
                    dag, project_id="test", runs_dir=tmp, out_dir=tmp,
                    cache_dir=Path(tmp) / "cache", raise_on_error=True,
                )
                self.assertEqual(result["dag_cache_hits"], hits)
                self.assertTrue(result["registry_committed"])
                self.assertEqual(list(result["part_step_paths"]), ["box"])
                self.assertTrue(Path(result["part_step_paths"]["box"]).is_file())
                self.assertEqual([f["part_id"] for f in result["output_files"]], ["box"])
                versions.add(result["version"])
            self.assertEqual(len(versions), 2)
