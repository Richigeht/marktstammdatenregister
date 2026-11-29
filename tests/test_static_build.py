import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from marktstammdatenregister.export_bess import artifact_digest


class StaticBuildTests(unittest.TestCase):
    def build(self, publish):
        return subprocess.run(
            [
                sys.executable, "-c",
                "from marktstammdatenregister.build_static_site import main; main()",
                "--publish-dir", str(publish),
            ],
            capture_output=True, text=True,
        )

    def test_astro_build_preserves_exported_data(self):
        with tempfile.TemporaryDirectory() as directory:
            publish = Path(directory) / 'dist'
            data = publish / 'data'
            data.mkdir(parents=True)
            sentinel = data / 'bess.geojson'
            sentinel.write_text('{"type":"FeatureCollection","features":[]}')
            (data / "summary.json").write_text(json.dumps({
                "export_profile": "public",
                "coordinate_precision_decimals": 2,
                "artifacts": {sentinel.name: artifact_digest(sentinel)},
            }))
            result = self.build(publish)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(sentinel.read_text(), '{"type":"FeatureCollection","features":[]}')
            self.assertIn('Battery storage, in perspective.', (publish / 'index.html').read_text())
            self.assertTrue(list((publish / '_astro').glob('*.js')))
            self.assertEqual((publish / 'CNAME').read_text().strip(), 'bess-atlas.yeah-cool.io')

    def test_astro_build_rejects_unverified_data(self):
        with tempfile.TemporaryDirectory() as directory:
            publish = Path(directory) / "dist"
            data = publish / "data"
            data.mkdir(parents=True)
            (data / "bess.geojson").write_text('{"type":"FeatureCollection","features":[]}')
            summary = data / "summary.json"
            summary.write_text('{"coordinate_precision_decimals": 2}')
            result = self.build(publish)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("Unverified public data", result.stderr)
            self.assertFalse((publish / "index.html").exists())

            sentinel = data / "bess.geojson"
            summary.write_text(json.dumps({
                "export_profile": "public",
                "coordinate_precision_decimals": 2,
                "artifacts": {sentinel.name: artifact_digest(sentinel)},
            }))
            (data / "bess.json").write_text('[{"latitude": 52.523456, "longitude": 13.406789}]')
            result = self.build(publish)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("Unverified public data", result.stderr)
            self.assertFalse((publish / "index.html").exists())
