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

    def test_cleanup_modes_are_distinct_datasets_without_raw_baseline(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for mode, enabled in (("enabled", "true"), ("disabled", "false")):
                flexraid = root / f"benchmark-performance-4KiB-{mode}" / "flexraid"
                flexraid.mkdir(parents=True)
                (flexraid / "summary.csv").write_text(
                    "filesystem,direction,label,elapsed_seconds\nflexraid,write,4KiB,1.0\n",
                    encoding="utf-8",
                )
                (flexraid / "run-metadata.json").write_text(
                    f'{{"cleanup_enabled":{enabled}}}', encoding="utf-8"
                )
            datasets = dashboard.discover_datasets(root)
            self.assertEqual(
                [item["label"] for item in datasets],
                ["4KiB / Cleanup off", "4KiB / Cleanup on"],
            )
            self.assertEqual(datasets[0]["data"]["summary"][0]["filesystem"], "flexraid")

    def test_dashboard_timeline_ranges_and_large_array_safe_extrema(self):
        template = Path(__file__).with_name("dashboard_template.html").read_text(encoding="utf-8")
        self.assertIn('data-timeline-range="all"', template)
        for phase in ('cold-write', 'cached-overwrite', 'cold-overwrite', 'cached-read', 'cold-read'):
            self.assertIn(f'data-timeline-range="{phase}"', template)
            self.assertIn(f"'{phase}'", template)
        self.assertIn('id="logicalWriteSelect"', template)
        self.assertIn('id="stripeWriteSelect"', template)
        self.assertIn("s.operation==='Orchestration.Write'", template)
        self.assertIn("phase.direction===timelineMode", template)
        self.assertIn("span.object_id||`legacy-write-${span.id}`", template)
        self.assertIn("span.operation==='Distribution.WriteStripeSetWriteStripe'", template)
        self.assertIn("span.stripe_id", template)
        self.assertIn("isDescendant(span,root.id)", template)
        self.assertIn("function selectedStripeWriteAncestors()", template)
        self.assertIn("parent.operation==='Orchestration.Write'", template)
        self.assertIn("...selectedStripeWriteAncestors()", template)
        self.assertIn("writes.some(write=>span.id===write.id)", template)
        self.assertIn("span.object_id===file.id", template)
        self.assertIn("stripeWriteSelect.addEventListener('change'", template)
        self.assertIn("logicalWriteSelect.addEventListener('change'", template)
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