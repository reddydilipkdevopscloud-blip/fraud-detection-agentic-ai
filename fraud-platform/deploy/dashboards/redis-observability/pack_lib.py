"""Shared builder + merger for the Redis observability dashboard widget pack.

Used by apply_pack.py (operator import into the target workspace) and
validate_pack.py (offline structural validation). Standard library only —
no Databricks SDK dependency, so the operator needs nothing beyond Python 3
plus a workspace token.

Design guarantees:
  * ADDITIVE ONLY: the merge touches datasets whose name starts with
    ``redisobs_`` and exactly one page named ``redis_observability``.
    Everything else in the operator's fresh export (datasets, pages,
    widgets, filters, variables, bookmarks, uiSettings) is preserved
    verbatim and asserted unchanged.
  * IDEMPOTENT: applying the pack twice produces the same result; the
    second apply replaces the first apply's page/datasets in full rather
    than duplicating them.
  * HONEST N/A: a section whose telemetry is not confirmed renders a text
    widget that says "N/A — Not Instrumented" with the reason. It never
    renders a query that would show fabricated or misleading zeros.
"""

from __future__ import annotations

import copy
import json
from typing import Any, Dict, List, Tuple

PACK_DATASET_PREFIX = "redisobs_"
PACK_PAGE_NAME = "redis_observability"
VIEW_PLACEHOLDER = "{{TELEMETRY_VIEW}}"
KAFKA_TABLE_PLACEHOLDER = "{{KAFKA_EVENTS_TABLE}}"
VALID_VARIANTS = ("live", "na")


class PackError(Exception):
    """Raised for any structural or binding problem with the pack."""


def load_json(path: str) -> Any:
    with open(path, "r", encoding="utf-8") as fh:
        return json.load(fh)


def _bt(name: str) -> str:
    return f"`{name}`"


def resolve_variant(section: Dict[str, Any], bindings: Dict[str, Any]) -> str:
    """Pick the section variant from bindings.sections[id], defaulting to the
    pack's declared default (always 'na' unless the operator confirms)."""
    sections = bindings.get("sections", {})
    variant = sections.get(section["id"], section.get("default", "na"))
    if variant not in VALID_VARIANTS:
        raise PackError(
            f"section {section['id']!r}: variant must be 'live' or 'na', got {variant!r}"
        )
    return variant


def telemetry_view(bindings: Dict[str, Any]) -> str:
    view = str(bindings.get("telemetry_view", "")).strip()
    if not view or "REPLACE_WITH" in view:
        raise PackError(
            "bindings.telemetry_view is not set: bind it to the fully-qualified "
            "name of the redis_telemetry view (see telemetry-view-template.sql). "
            "Sections left 'na' never query it, so the pack can still be applied "
            "as an honest N/A page."
        )
    return view


def resolve_dataset(
    dataset: Dict[str, Any], view: str | None, kafka_table: str | None = None
) -> Dict[str, Any]:
    """Materialize a pack dataset into lvdash form, substituting bound names.

    Supports BOTH pack bindings: {{TELEMETRY_VIEW}} (the redis telemetry
    view) and {{KAFKA_EVENTS_TABLE}} (the kafka_events audit table).
    Unbound placeholders survive so apply-time leftover checks flag them
    loudly instead of silently producing broken SQL.
    """
    lines = list(dataset["queryLines"])
    placeholders = (VIEW_PLACEHOLDER, KAFKA_TABLE_PLACEHOLDER)
    if view is None and kafka_table is None:
        # Only allowed when nothing live references this dataset; validate()
        # enforces that. Keep placeholders so validation can flag leftovers.
        text = "\n".join(lines)
        if not any(p in text for p in placeholders):
            raise PackError(f"dataset {dataset['name']}: no view placeholder found")
        return {"name": dataset["name"], "displayName": dataset["displayName"], "queryLines": lines}
    out = "\n".join(lines)
    if view is not None:
        out = out.replace(VIEW_PLACEHOLDER, view)
    if kafka_table is not None:
        out = out.replace(KAFKA_TABLE_PLACEHOLDER, kafka_table)
    return {
        "name": dataset["name"],
        "displayName": dataset["displayName"],
        "queryLines": out.split("\n"),
    }


def _counter(desc: Dict[str, Any]) -> Dict[str, Any]:
    fmt = desc.get("format", "count")
    if fmt == "percent":
        format_obj = {
            "type": "number-percent",
            "decimalPlaces": {"type": "max", "places": 1},
        }
    else:
        format_obj = {
            "type": "number-plain",
            "abbreviation": "none",
            "decimalPlaces": {"type": "max", "places": 0},
        }
    field_name = f"{desc['field']}_{desc['agg'].lower()}"
    return {
        "widget": {
            "name": desc["name"],
            "queries": [
                {
                    "name": "main",
                    "query": {
                        "datasetName": desc["dataset"],
                        "fields": [
                            {
                                "name": field_name,
                                "expression": f"{desc['agg']}({_bt(desc['field'])})",
                            }
                        ],
                        "disaggregated": False,
                    },
                }
            ],
            "spec": {
                "version": 2,
                "widgetType": "counter",
                "frame": {"title": desc["title"], "showTitle": True},
                "encodings": {
                    "value": {
                        "fieldName": field_name,
                        "displayName": desc["title"],
                        "format": format_obj,
                    }
                },
                "data": {"queryName": "main"},
            },
        },
        "position": _pos(desc["pos"]),
    }


def _y_encoding(y: Any) -> Tuple[List[Dict[str, Any]], Any]:
    """Return (query fields, y encoding) for one or many y measures."""
    items = y if isinstance(y, list) else [y]
    fields, enc_fields = [], []
    for _i, item in enumerate(items):
        agg = item.get("agg")
        if agg:
            name = f"{item['field']}_{agg.lower()}"
            expr = f"{agg}({_bt(item['field'])})"
        else:
            name = item["field"]
            expr = _bt(item["field"])
        fields.append({"name": name, "expression": expr})
        enc_fields.append({"fieldName": name, "displayName": item.get("display", name)})
    if isinstance(y, list):
        encoding = {
            "fields": enc_fields,
            "scale": {"type": "quantitative"},
        }
    else:
        encoding = {
            "fieldName": enc_fields[0]["fieldName"],
            "displayName": enc_fields[0]["displayName"],
            "scale": {"type": "quantitative"},
        }
    return fields, encoding


def _line_or_bar(desc: Dict[str, Any], widget_type: str) -> Dict[str, Any]:
    x = desc["x"]
    fields = [{"name": x["field"], "expression": _bt(x["field"])}]
    if desc.get("color"):
        fields.append({"name": desc["color"]["field"], "expression": _bt(desc["color"]["field"])})
    y_fields, y_encoding = _y_encoding(desc["y"])
    fields.extend(y_fields)
    encodings: Dict[str, Any] = {
        "x": {
            "fieldName": x["field"],
            "displayName": x.get("display", x["field"]),
            "scale": {"type": x["scale"]},
        },
        "y": y_encoding,
    }
    if desc.get("color"):
        encodings["color"] = {
            "fieldName": desc["color"]["field"],
            "displayName": desc["color"].get("display", desc["color"]["field"]),
            "scale": {"type": "categorical"},
        }
    disaggregated = not any(item.get("agg") for item in (desc["y"] if isinstance(desc["y"], list) else [desc["y"]]))
    return {
        "widget": {
            "name": desc["name"],
            "queries": [
                {
                    "name": "main",
                    "query": {
                        "datasetName": desc["dataset"],
                        "fields": fields,
                        "disaggregated": disaggregated,
                    },
                }
            ],
            "spec": {
                "version": 3 if widget_type in ("line", "bar") else 2,
                "widgetType": widget_type,
                "frame": {"title": desc["title"], "showTitle": True},
                "encodings": encodings,
                "data": {"queryName": "main"},
            },
        },
        "position": _pos(desc["pos"]),
    }


def _table(desc: Dict[str, Any]) -> Dict[str, Any]:
    fields = [{"name": c["field"], "expression": _bt(c["field"])} for c in desc["columns"]]
    columns = [
        {"fieldName": c["field"], "displayName": c["display"]} for c in desc["columns"]
    ]
    row_order = [{"by": "column-reversed", "field": {"index": desc["sort_desc"]}}] if desc.get("sort_desc") is not None else []
    spec: Dict[str, Any] = {
        "version": 2,
        "widgetType": "table",
        "frame": {"title": desc["title"], "showTitle": True},
        "encodings": {"columns": columns},
        "data": {"queryName": "main"},
    }
    if row_order:
        spec["encodings"]["rowOrder"] = row_order
    return {
        "widget": {
            "name": desc["name"],
            "queries": [
                {
                    "name": "main",
                    "query": {
                        "datasetName": desc["dataset"],
                        "fields": fields,
                        "disaggregated": True,
                    },
                }
            ],
            "spec": spec,
        },
        "position": _pos(desc["pos"]),
    }


def _text(desc: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "widget": {"name": desc["name"], "multilineTextboxSpec": {"lines": list(desc["lines"])}},
        "position": _pos(desc["pos"]),
    }


def _pos(pos: List[int]) -> Dict[str, int]:
    x, y, w, h = pos
    return {"x": x, "y": y, "width": w, "height": h}


def build_widget(desc: Dict[str, Any]) -> Dict[str, Any]:
    kind = desc["kind"]
    if kind == "counter":
        return _counter(desc)
    if kind == "line":
        return _line_or_bar(desc, "line")
    if kind == "bar":
        return _line_or_bar(desc, "bar")
    if kind == "table":
        return _table(desc)
    if kind == "text":
        return _text(desc)
    raise PackError(f"unknown widget kind {kind!r}")


def build_na_widget(section: Dict[str, Any], slot_desc: Dict[str, Any]) -> Dict[str, Any]:
    """A text widget mirroring the live slot's position, with the honest reason."""
    return _text(
        {
            "kind": "text",
            "name": slot_desc["name"] + "_na",
            "pos": slot_desc["pos"],
            "lines": [
                f"**{slot_desc['title']} — N/A (Not Instrumented)**",
                section["na_reason"],
            ],
        }
    )


def build_fragment(
    pack: Dict[str, Any], bindings: Dict[str, Any]
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """Build the (datasets, page) fragment for the given bindings.

    Returns (fragment, report) where fragment is ready to merge into a
    serialized dashboard dict and report summarizes variants chosen.
    """
    view = None
    if str(bindings.get("telemetry_view", "")).strip() and "REPLACE_WITH" not in str(
        bindings.get("telemetry_view")
    ):
        view = str(bindings["telemetry_view"]).strip()
    kafka_table = None
    if str(bindings.get("kafka_events_table", "")).strip() and "REPLACE_WITH" not in str(
        bindings.get("kafka_events_table")
    ):
        kafka_table = str(bindings["kafka_events_table"]).strip()

    datasets_by_name = {d["name"]: d for d in pack["datasets"]}
    chosen: Dict[str, str] = {}
    needed_datasets: Dict[str, Dict[str, Any]] = {}
    layout: List[Dict[str, Any]] = []

    for static_desc in pack["static_widgets"]:
        layout.append(build_widget(static_desc))

    for section in pack["sections"]:
        variant = resolve_variant(section, bindings)
        chosen[section["id"]] = variant
        if variant == "live":
            if view is None and kafka_table is None:
                raise PackError(
                    f"section {section['id']} is 'live' but no binding is set "
                    "(telemetry_view for telemetry datasets, kafka_events_table "
                    "for kafka_events datasets)"
                )
            for slot in section["live"]:
                ds_name = slot.get("dataset")
                if ds_name:
                    if ds_name not in datasets_by_name:
                        raise PackError(f"section {section['id']}: unknown dataset {ds_name}")
                    needed_datasets[ds_name] = resolve_dataset(
                        datasets_by_name[ds_name], view, kafka_table
                    )
                layout.append(build_widget(slot))
        else:
            for slot in section["live"]:  # mirror the same slots with N/A text
                layout.append(build_na_widget(section, slot))

    fragment = {
        "datasets": [needed_datasets[name] for name in sorted(needed_datasets)],
        "page": {
            "name": pack["page"]["name"],
            "displayName": pack["page"]["displayName"],
            "pageType": pack["page"].get("pageType", "PAGE_TYPE_CANVAS"),
            "layoutVersion": "GRID_V1",
            "layout": layout,
        },
    }
    report = {
        "variants": chosen,
        "live_datasets": sorted(needed_datasets),
        "na_sections": sorted(k for k, v in chosen.items() if v == "na"),
    }
    return fragment, report


def merge(
    dashboard: Dict[str, Any], pack: Dict[str, Any], bindings: Dict[str, Any]
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """Merge the pack into a serialized dashboard dict (ADDITIVE, IDEMPOTENT).

    Returns (new_dashboard, summary). Raises PackError if any pre-existing
    pack content would conflict in an unexpected way.
    """
    fragment, report = build_fragment(pack, bindings)
    new_dash = copy.deepcopy(dashboard)

    existing_datasets = new_dash.get("datasets", [])
    before_names = [d.get("name") for d in existing_datasets]
    kept_datasets = [d for d in existing_datasets if not str(d.get("name", "")).startswith(PACK_DATASET_PREFIX)]
    removed = len(existing_datasets) - len(kept_datasets)
    kept_datasets.extend(fragment["datasets"])
    new_dash["datasets"] = kept_datasets

    pages = new_dash.get("pages", [])
    kept_pages = [p for p in pages if p.get("name") != PACK_PAGE_NAME]
    removed_pages = len(pages) - len(kept_pages)
    new_page = dict(fragment["page"])
    kept_pages.append(new_page)
    new_dash["pages"] = kept_pages

    # Safety assertions: non-pack content preserved verbatim.
    after_names = [d.get("name") for d in new_dash["datasets"]]
    preserved_dataset_names = [n for n in before_names if not str(n).startswith(PACK_DATASET_PREFIX)]
    for n in preserved_dataset_names:
        if n not in after_names:
            raise PackError(f"merge would have dropped unrelated dataset {n!r}")
    kept_page_sigs = [json.dumps(p, sort_keys=True) for p in kept_pages]
    for p in pages:
        if p.get("name") == PACK_PAGE_NAME:
            continue
        if json.dumps(p, sort_keys=True) not in kept_page_sigs:
            raise PackError(f"merge would have altered unrelated page {p.get('name')!r}")

    pack_dataset_names = {d["name"] for d in fragment["datasets"]}
    for name in pack_dataset_names:
        if after_names.count(name) != 1:
            raise PackError(f"dataset {name!r} not exactly once after merge")

    summary = {
        **report,
        "replaced_pack_datasets": removed,
        "replaced_pack_pages": removed_pages,
        "widgets_on_page": len(new_page["layout"]),
    }
    return new_dash, summary


def placeholder_leftovers(dashboard: Dict[str, Any]) -> List[str]:
    """Any pack dataset still containing an unbound placeholder."""
    placeholders = (VIEW_PLACEHOLDER, KAFKA_TABLE_PLACEHOLDER)
    leftovers = []
    for d in dashboard.get("datasets", []):
        if str(d.get("name", "")).startswith(PACK_DATASET_PREFIX):
            if any(p in line for line in d.get("queryLines", []) for p in placeholders):
                leftovers.append(d["name"])
    return leftovers
