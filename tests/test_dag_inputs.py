import json
import os
import tempfile
import unittest
from pathlib import Path

from cegitsu.binary_manager import find_existing_binary
from cegitsu.client import run_feature_dag, run_recipe


def write_box(path, distance):
    run_recipe({"steps": [
        {"cmd": "extrude", "distance_mm": distance, "out": "a",
         "profile": {"outer": [[0, 0], [10, 0], [10, 10], [0, 10]]}},
        {"cmd": "save_step", "handle": "a", "path": str(path)},
    ]}, out_dir=path.parent, raise_on_error=True)


@unittest.skipUnless(find_existing_binary(), "Run python -m cegitsu install first")
class DagInputTest(unittest.TestCase):
    def test_same_name_in_working_directory_never_shadows_dag_input(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.addCleanup(os.chdir, Path.cwd())
        os.chdir(tmp.name)
        sub = Path("sub")
        sub.mkdir()
        write_box(Path.cwd() / "part.step", 40)
        source = sub.resolve() / "part.step"
        write_box(source, 5)
        for field in ("path", "in"):
            with self.subTest(field=field):
                dag = sub / "dag.json"
                dag.write_text(json.dumps({
                    "nodes": [{"id": "a", "op": "load_step", field: "part.step"}],
                    "outputs": [{"node": "a", "part_id": "box", "path": "box.step"}],
                }))
                result = run_feature_dag(dag, runs_dir=tmp.name, raise_on_error=True)
                self.assertEqual(result["node_reports"][0]["volume_mm3"], 500)
                self.assertTrue((sub / "box.step").is_file())
                self.assertEqual(run_feature_dag(dag, runs_dir=tmp.name)["dag_cache_hits"], 1)
                write_box(source, 8)
                updated = run_feature_dag(dag, runs_dir=tmp.name, raise_on_error=True)
                self.assertEqual(updated["dag_cache_hits"], 0)
                self.assertEqual(updated["node_reports"][0]["volume_mm3"], 800)
                source.unlink()
                self.assertFalse(run_feature_dag(dag, runs_dir=tmp.name)["ok"])
                write_box(source, 5)
