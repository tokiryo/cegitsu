import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from cegitsu.mesh_adapter import CallableMeshBackend, MeshAdapter, validate_and_normalize_mesh


def triangle(indices):
    return dict(positions=[0, 0, 0, 1, 0, 0, 0, 1, 0], normals=[0, 0, 1] * 3,
                indices=indices, faces=[], edges=[])


class MeshIndexTest(unittest.TestCase):
    def test_valid_triangle(self):
        self.assertEqual(validate_and_normalize_mesh(triangle([0, 1, 2]))["indices"], [0, 1, 2])

    def test_invalid_vertex_references(self):
        for index in (-1, 3, 1.5, 1.0, True, False, "1", None):
            with self.subTest(index=index):
                with self.assertRaises(ValueError) as caught:
                    validate_and_normalize_mesh(triangle([0, index, 2]))
                self.assertIn("indices[1]", str(caught.exception))
                self.assertIn(repr(index), str(caught.exception))

    def test_legacy_cache_is_bypassed_and_invalid_backend_output_not_cached(self):
        with tempfile.TemporaryDirectory() as tmp:
            step = Path(tmp) / "triangle.step"
            step.write_bytes(b"test")
            digest = hashlib.sha256(step.read_bytes()).hexdigest()[:20]
            legacy = Path(tmp) / f"{digest}.v1.json.gz"
            legacy.write_bytes(b"unchecked")
            raw = json.dumps(triangle([0, 1, 3])).encode()
            adapter = MeshAdapter(cache_dir=Path(tmp), backend=CallableMeshBackend(lambda path: raw))
            with self.assertRaisesRegex(ValueError, r"indices\[2\]"):
                adapter.get_cached_mesh_gz(step)
            self.assertEqual(list(Path(tmp).glob("*.gz")), [legacy])
