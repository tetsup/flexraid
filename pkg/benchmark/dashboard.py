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
    metadata = read_json(flexraid / "run-metadata.json", {})
    return {
        "io_size": next(iter(read_summary(flexraid / "summary.csv")), {}).get("label", ""),
        "cleanup_enabled": metadata.get("cleanup_enabled"),
        "summary": read_summary(raw / "summary.csv") + read_summary(flexraid / "summary.csv"),
        "trace": trace,
        "system": read_jsonl(flexraid / "system.jsonl"),
        "raw_system": read_jsonl(raw / "system.jsonl"),
        "go_metrics": read_jsonl(flexraid / "go-runtime-metrics.jsonl"),
        "phases": read_jsonl(flexraid / "phase-timeline.jsonl"),
    }


def _sort_key(item):
    import re

    match = re.match(r"(\d+)(KiB|MiB)", item["label"])
    if not match:
        return (2, item["label"])
    return (0, int(match.group(1)) * (1024 if match.group(2) == "MiB" else 1), item["label"])


def _embedded_json(value):
    return (
        json.dumps(value, ensure_ascii=False, separators=(",", ":"))
        .replace("<", "\\u003c")
        .replace(">", "\\u003e")
        .replace("&", "\\u0026")
    )


def discover_datasets(root):
    roots = [root] if (root / "raw").is_dir() or (root / "flexraid").is_dir() else sorted(
        path for path in root.iterdir() if path.is_dir()
    )
    datasets = []
    for dataset_root in roots:
        if not (dataset_root / "raw").is_dir() and not (dataset_root / "flexraid").is_dir():
            continue
        data = build_data(dataset_root)
        label = data["io_size"] or dataset_root.name
        if data["cleanup_enabled"] is not None:
            label = f"{label} / Cleanup {'on' if data['cleanup_enabled'] else 'off'}"
        datasets.append({"label": label, "data": data})
    return sorted(datasets, key=_sort_key)


def generate(root, output):
    dashboard_template = Path(__file__).with_name("dashboard_template.html").read_text(encoding="utf-8")
    index_template = Path(__file__).with_name("dashboard_index_template.html").read_text(encoding="utf-8")
    rendered = []
    for dataset in discover_datasets(root):
        html = dashboard_template.replace("{{DATA}}", _embedded_json(dataset["data"]))
        rendered.append({"label": dataset["label"], "html": html})
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(index_template.replace("{{DATASETS}}", _embedded_json(rendered)), encoding="utf-8")
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True, help="benchmark-results directory")
    parser.add_argument("--output", type=Path, required=True, help="generated HTML path")
    args = parser.parse_args()
    print(f"Generated dashboard: {generate(args.input, args.output)}")


if __name__ == "__main__":
    main()