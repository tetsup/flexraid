import json
import tempfile
import unittest
from pathlib import Path

import dashboard


class DashboardGenerationTest(unittest.TestCase):
    def test_generates_self_contained_dashboard_with_trace_and_metrics(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ("raw", "flexraid"):
                (root / name).mkdir()
            (root / "flexraid" / "trace.json").write_text(
                json.dumps({"Trace": {"started_at_unix_ns": 123, "spans": []}}),
                encoding="utf-8",
            )
            (root / "flexraid" / "go-runtime-metrics.jsonl").write_text(
                '{"unix_time_ns":123,"worker_metrics":{}}\n', encoding="utf-8"
            )
            (root / "flexraid" / "phase-timeline.jsonl").write_text(
                '{"direction":"write","started_at_unix_ns":123}\n', encoding="utf-8"
            )
            output = root / "index.html"
            dashboard.generate(root, output)
            rendered = output.read_text(encoding="utf-8")
            self.assertIn('id="dashboard-data"', rendered)
            self.assertIn('"started_at_unix_ns":123', rendered)
            self.assertIn('"direction":"write"', rendered)
            self.assertIn("Execution timeline", rendered)
            self.assertNotIn("{{DATA}}", rendered)

    def test_jsonl_reports_invalid_line_number(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "broken.jsonl"
            path.write_text('{"ok":true}\nnot-json\n', encoding="utf-8")
            with self.assertRaisesRegex(ValueError, r"broken.jsonl:2"):
                dashboard.read_jsonl(path)


if __name__ == "__main__":
    unittest.main()
