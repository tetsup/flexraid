import json
import tempfile
import unittest
from pathlib import Path

import dashboard


class DashboardGenerationTest(unittest.TestCase):
    def test_generates_combined_offline_dashboard_with_embedded_data(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for label, timestamp in (("benchmark-performance-4KiB", 123), ("benchmark-performance-64KiB", 456)):
                dataset = root / label
                for name in ("raw", "flexraid"):
                    (dataset / name).mkdir(parents=True)
                (dataset / "flexraid" / "summary.csv").write_text(
                    "filesystem,direction,label,elapsed_seconds\nflexraid,write," + label.rsplit("-", 1)[-1] + ",1.0\n",
                    encoding="utf-8",
                )
                (dataset / "flexraid" / "trace.json").write_text(
                    json.dumps({"Trace": {"started_at_unix_ns": timestamp, "spans": []}}),
                    encoding="utf-8",
                )
                (dataset / "flexraid" / "go-runtime-metrics.jsonl").write_text(
                    json.dumps({"unix_time_ns": timestamp, "worker_metrics": {}}) + "\n", encoding="utf-8"
                )
                (dataset / "flexraid" / "phase-timeline.jsonl").write_text(
                    json.dumps({"direction": "write", "started_at_unix_ns": timestamp}) + "\n", encoding="utf-8"
                )
            output = root / "index.html"
            dashboard.generate(root, output)
            rendered = output.read_text(encoding="utf-8")
            self.assertIn('id="dashboard-data"', rendered)
            self.assertIn("All measurements embedded", rendered)
            self.assertIn("frame.srcdoc=item.html", rendered)
            self.assertNotIn("fetch(", rendered)
            start = rendered.index('<script id="dashboard-data" type="application/json">') + len('<script id="dashboard-data" type="application/json">')
            end = rendered.index("</script>", start)
            datasets = json.loads(rendered[start:end])
            self.assertEqual([item["label"] for item in datasets], ["4KiB", "64KiB"])
            for item, timestamp in zip(datasets, (123, 456)):
                self.assertIn('id="dashboard-data"', item["html"])
                self.assertIn(f'"started_at_unix_ns":{timestamp}', item["html"])
                self.assertNotIn("{{DATA}}", item["html"])

    def test_dashboard_timeline_ranges_and_large_array_safe_extrema(self):
        template = Path(__file__).with_name("dashboard_template.html").read_text(encoding="utf-8")
        self.assertIn('data-timeline-range="all"', template)
        self.assertIn('data-timeline-range="write"', template)
        self.assertIn('data-timeline-range="overwrite"', template)
        self.assertIn('data-timeline-range="read"', template)
        self.assertIn("function minMax(values)", template)
        self.assertNotRegex(template, r"Math\.(?:min|max)\(\.\.\.")

    def test_jsonl_reports_invalid_line_number(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "broken.jsonl"
            path.write_text('{"ok":true}\nnot-json\n', encoding="utf-8")
            with self.assertRaisesRegex(ValueError, r"broken.jsonl:2"):
                dashboard.read_jsonl(path)


if __name__ == "__main__":
    unittest.main()
