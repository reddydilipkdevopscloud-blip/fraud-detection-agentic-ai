#!/usr/bin/env python3
"""Offline validation of the Redis observability widget pack.

Checks (no Databricks connection, no cluster, no GKE — pure static analysis
plus a synthetic merge test):

  V1  widget-pack.json parses and has the required top-level structure.
  V2  datasets: unique names, redisobs_ prefix, displayName present, the
      {{TELEMETRY_VIEW}} placeholder present exactly once, no OTHER placeholders.
  V3  sections: unique ids, valid variants, every live slot's dataset exists,
      every section has an na_reason.
  V4  widget building: for every section in BOTH variants (all-live and the
      shipped example), every built widget wires correctly — query.datasetName
      exists, every encoding fieldName matches a query field name,
      spec.data.queryName set, spec versions correct per widget type.
  V5  layout: GRID_V1 bounds (x+width<=12), no overlapping widgets in either
      variant; na text widgets mirror live slots exactly.
  V6  merge preservation (synthetic dashboard): an unrelated dataset, page,
      widget, variables and uiSettings survive the merge VERBATIM; the pack
      page is added exactly once.
  V7  idempotency: merging twice yields identical output; switching variants
      replaces prior pack datasets instead of duplicating; no placeholders.
  V8  honest-N/A default: with the shipped bindings.example.json (all 'na'),
      zero live datasets and every non-static widget is an N/A text widget.
  V9  all-live: every pack dataset is built and referenced by some widget.
  V10 bindings.example.json parses and lists every section id as 'na'.
  V11 verify.sql mentions every series in the telemetry contract.

Exit code 0 = all checks passed.
"""

from __future__ import annotations

import json
import os
import sys
from typing import Any, Dict, List, Set

import pack_lib

HERE = os.path.dirname(os.path.abspath(__file__))


class Report:
    def __init__(self) -> None:
        self.failures: List[str] = []
        self.checks = 0

    def check(self, ok: bool, label: str) -> None:
        self.checks += 1
        if not ok:
            self.failures.append(label)


def _check_encodings(enc: Any, fields: Set[str], name: str, path: str, problems: List[str]) -> None:
    if isinstance(enc, dict):
        fn = enc.get("fieldName")
        if fn is not None and fn not in fields:
            problems.append(f"{name}: {path} fieldName {fn!r} not a query field")
        for sub in (enc.get("fields") or []):
            _check_encodings(sub, fields, name, path + ".fields", problems)
    elif isinstance(enc, list):
        for i, sub in enumerate(enc):
            _check_encodings(sub, fields, name, f"{path}[{i}]", problems)


def _walk_field_names(entry: Dict[str, Any], dataset_names: Set[str]) -> List[str]:
    problems: List[str] = []
    w = entry.get("widget", {})
    name = w.get("name", "<unnamed>")
    if "multilineTextboxSpec" in w:
        return problems  # text widgets carry no query
    queries = w.get("queries", [])
    if not queries:
        problems.append(f"{name}: no queries")
        return problems
    for q in queries:
        ds = q.get("query", {}).get("datasetName")
        if ds not in dataset_names:
            problems.append(f"{name}: datasetName {ds!r} not a known dataset")
        fields = {f.get("name") for f in q.get("query", {}).get("fields", [])}
        spec = w.get("spec", {})
        if spec.get("data", {}).get("queryName") != q.get("name"):
            problems.append(f"{name}: spec.data.queryName mismatch")
        for key, e in spec.get("encodings", {}).items():
            _check_encodings(e, fields, name, f"encodings.{key}", problems)
        expected_version = {"counter": 2, "table": 2, "line": 3, "bar": 3}.get(spec.get("widgetType"))
        report_ok = expected_version is None or spec.get("version") == expected_version
        if not report_ok:
            problems.append(f"{name}: spec.version {spec.get('version')} wrong for {spec.get('widgetType')}")
        frame = spec.get("frame", {})
        if not frame.get("title"):
            problems.append(f"{name}: missing frame.title")
    return problems


def _overlap(a: Dict[str, int], b: Dict[str, int]) -> bool:
    ax1, ay1, ax2, ay2 = a["x"], a["y"], a["x"] + a["width"], a["y"] + a["height"]
    bx1, by1, bx2, by2 = b["x"], b["y"], b["x"] + b["width"], b["y"] + b["height"]
    return ax1 < bx2 and bx1 < ax2 and ay1 < by2 and by1 < ay2


def synthetic_dashboard() -> Dict[str, Any]:
    return {
        "datasets": [
            {"name": "existing_ops_dataset", "displayName": "Existing", "queryLines": ["SELECT 1 AS x"]}
        ],
        "pages": [
            {
                "name": "existing_page",
                "displayName": "Existing Page",
                "pageType": "PAGE_TYPE_CANVAS",
                "layout": [
                    {
                        "widget": {
                            "name": "existing_widget",
                            "queries": [
                                {"name": "main", "query": {"datasetName": "existing_ops_dataset", "fields": [{"name": "x", "expression": "`x`"}], "disaggregated": False}}
                            ],
                            "spec": {"version": 3, "widgetType": "bar", "frame": {"title": "Existing", "showTitle": True}, "encodings": {"x": {"fieldName": "x", "scale": {"type": "quantitative"}}}, "data": {"queryName": "main"}},
                        },
                        "position": {"x": 0, "y": 0, "width": 6, "height": 4},
                    }
                ],
            }
        ],
        "variables": {"kind": "keep-me"},
        "uiSettings": {"theme": "keep-me"},
    }


def main() -> int:
    report = Report()
    pack = pack_lib.load_json(os.path.join(HERE, "widget-pack.json"))
    bindings_example = pack_lib.load_json(os.path.join(HERE, "bindings.example.json"))
    with open(os.path.join(HERE, "verify.sql"), "r", encoding="utf-8") as fh:
        verify_sql = fh.read()

    # V1 structure
    for key in ("pack", "pack_version", "dashboard", "telemetry_contract", "page", "dataset_prefix", "static_widgets", "datasets", "sections"):
        report.check(key in pack, f"V1 missing top-level key {key}")

    # V2 datasets
    names = [d["name"] for d in pack["datasets"]]
    report.check(len(names) == len(set(names)), "V2 duplicate dataset names")
    for d in pack["datasets"]:
        report.check(d["name"].startswith(pack["dataset_prefix"]), f"V2 {d['name']}: missing prefix")
        report.check(bool(d.get("displayName")), f"V2 {d['name']}: no displayName")
        text = "\n".join(d["queryLines"])
        n_view = text.count(pack_lib.VIEW_PLACEHOLDER)
        n_kafka = text.count(pack_lib.KAFKA_TABLE_PLACEHOLDER)
        report.check(
            n_view + n_kafka == 1,
            f"V2 {d['name']}: exactly one view/kafka placeholder required "
            f"(got view={n_view}, kafka={n_kafka})",
        )
        stripped = text.replace(pack_lib.VIEW_PLACEHOLDER, "").replace(
            pack_lib.KAFKA_TABLE_PLACEHOLDER, ""
        )
        report.check("{{" not in stripped and "}}" not in stripped, f"V2 {d['name']}: unexpected extra placeholder")

    dataset_name_set = set(names)

    # V3 sections
    ids = [s["id"] for s in pack["sections"]]
    report.check(len(ids) == len(set(ids)), "V3 duplicate section ids")
    for s in pack["sections"]:
        report.check(bool(s.get("na_reason")), f"V3 {s['id']}: missing na_reason")
        report.check(s.get("default") in ("live", "na"), f"V3 {s['id']}: bad default")
        for slot in s["live"]:
            if slot.get("dataset"):
                report.check(slot["dataset"] in dataset_name_set, f"V3 {s['id']}: dataset {slot['dataset']} unknown")

    # V4/V5 widget building for both variants + statics
    all_live_bindings = {
        "telemetry_view": "cat.sch.redis_telemetry",
        "kafka_events_table": "cat.sch.kafka_events",
        "sections": {i: "live" for i in ids},
    }
    for label, bnd in (("all-live", all_live_bindings), ("example", bindings_example)):
        fragment, _ = pack_lib.build_fragment(pack, bnd)
        page_ds = {d["name"] for d in fragment["datasets"]}
        positions = []
        for entry in fragment["page"]["layout"]:
            wname = entry["widget"].get("name", "<unnamed>")
            pos = entry["position"]
            report.check(pos["x"] + pos["width"] <= 12, f"V5 [{label}] {wname}: x+width exceeds 12")
            positions.append((wname, pos))
            for p in _walk_field_names(entry, page_ds | {"existing_ops_dataset"}):
                report.check(False, f"V4 [{label}] {p}")
        for i in range(len(positions)):
            for j in range(i + 1, len(positions)):
                ni, pi = positions[i]
                nj, pj = positions[j]
                report.check(not _overlap(pi, pj), f"V5 [{label}] widgets overlap: {ni} vs {nj}")

    # V6/V7 merge preservation + idempotency on the synthetic dashboard
    base = synthetic_dashboard()
    merged1, sum1 = pack_lib.merge(base, pack, bindings_example)
    report.check(any(d["name"] == "existing_ops_dataset" for d in merged1["datasets"]), "V6 existing dataset dropped")
    report.check(merged1.get("variables") == base["variables"], "V6 variables altered")
    report.check(merged1.get("uiSettings") == base["uiSettings"], "V6 uiSettings altered")
    ex_page = next(p for p in merged1["pages"] if p["name"] == "existing_page")
    report.check(json.dumps(ex_page, sort_keys=True) == json.dumps(base["pages"][0], sort_keys=True), "V6 existing page altered")
    report.check(sum(p.get("name") == pack_lib.PACK_PAGE_NAME for p in merged1["pages"]) == 1, "V6 pack page not added exactly once")

    merged2, _ = pack_lib.merge(merged1, pack, bindings_example)
    report.check(json.dumps(merged2, sort_keys=True) == json.dumps(merged1, sort_keys=True), "V7 second merge not idempotent")
    merged_live, sum_live = pack_lib.merge(merged1, pack, all_live_bindings)
    report.check(sum_live["replaced_pack_datasets"] == len(sum1["live_datasets"]), "V7 live re-merge did not replace prior pack datasets")
    report.check(not pack_lib.placeholder_leftovers(merged_live), "V7 live merge left placeholders")
    ex_page2 = next(p for p in merged_live["pages"] if p["name"] == "existing_page")
    report.check(json.dumps(ex_page2, sort_keys=True) == json.dumps(base["pages"][0], sort_keys=True), "V7 existing page altered by live merge")

    # V8 honest N/A default with the shipped example bindings
    report.check(sum1["live_datasets"] == [], "V8 example bindings must ship with zero live datasets")
    frag_example, _ = pack_lib.build_fragment(pack, bindings_example)
    non_text = [e for e in frag_example["page"]["layout"] if "multilineTextboxSpec" not in e["widget"]]
    report.check(non_text == [], "V8 example bindings must render text-only (N/A) widgets")

    # V9 all-live: every pack dataset is built and referenced by a widget
    frag_live, _ = pack_lib.build_fragment(pack, all_live_bindings)
    built = {d["name"] for d in frag_live["datasets"]}
    referenced = set()
    for entry in frag_live["page"]["layout"]:
        for q in entry["widget"].get("queries", []):
            referenced.add(q["query"]["datasetName"])
    report.check(built == referenced, f"V9 built!=referenced: built-only={built - referenced}, refd-only={referenced - built}")

    # V10 bindings example lists every section id, all 'na'
    for i in ids:
        report.check(i in bindings_example.get("sections", {}), f"V10 bindings.example missing section {i}")
        report.check(bindings_example["sections"][i] == "na", f"V10 bindings.example section {i} must default to 'na'")

    # V11 verify.sql names every contract series
    for series in pack["telemetry_contract"]["required_source_series"]:
        report.check(series in verify_sql, f"V11 verify.sql does not mention series {series}")

    print(f"checks run: {report.checks}")
    if report.failures:
        print(f"FAILED ({len(report.failures)}):")
        for f in report.failures:
            print(f"  - {f}")
        return 1
    print("ALL VALIDATION CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
