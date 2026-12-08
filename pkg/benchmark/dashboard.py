#!/usr/bin/env python3
"""Build a self-contained SPA dashboard from benchmark artifact files."""

import argparse
import csv
import json
from pathlib import Path


def read_jsonl(path):
    records = []
    if not path.exists():
        return records
    with path.open(encoding="utf-8") as stream:
        for line_number, line in enumerate(stream, 1):
            if not line.strip():
                continue
            try:
                records.append(json.loads(line))
            except json.JSONDecodeError as error:
                raise ValueError(f"{path}:{line_number}: invalid JSON: {error}") from error
    return records


def read_summary(path):
    if not path.exists():
        return []
    with path.open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def read_json(path, default):
    if not path.exists():
        return default
    with path.open(encoding="utf-8") as stream:
        return json.load(stream)


def build_data(root):
    flexraid = root / "flexraid"
    raw = root / "raw"
    trace_document = read_json(flexraid / "trace.json", {})
    trace = trace_document.get("trace", trace_document.get("Trace", trace_document))
    return {
        "io_size": next(iter(read_summary(flexraid / "summary.csv")), {}).get("label", ""),
        "summary": read_summary(raw / "summary.csv") + read_summary(flexraid / "summary.csv"),
        "trace": trace,
        "system": read_jsonl(flexraid / "system.jsonl"),
        "raw_system": read_jsonl(raw / "system.jsonl"),
        "go_metrics": read_jsonl(flexraid / "go-runtime-metrics.jsonl"),
        "phases": read_jsonl(flexraid / "phase-timeline.jsonl"),
    }


def generate(root, output):
    template_path = Path(__file__).with_name("dashboard_template.html")
    template = template_path.read_text(encoding="utf-8")
    payload = json.dumps(build_data(root), ensure_ascii=False, separators=(",", ":"))
    payload = payload.replace("<", "\\u003c").replace(">", "\\u003e").replace("&", "\\u0026")
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(template.replace("{{DATA}}", payload), encoding="utf-8")
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True, help="benchmark-results directory")
    parser.add_argument("--output", type=Path, required=True, help="generated HTML path")
    args = parser.parse_args()
    print(f"Generated dashboard: {generate(args.input, args.output)}")


if __name__ == "__main__":
    main()
