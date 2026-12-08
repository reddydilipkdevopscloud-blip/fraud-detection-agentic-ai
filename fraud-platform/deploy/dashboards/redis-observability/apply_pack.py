#!/usr/bin/env python3
"""Apply the Redis observability widget pack to an EXISTING Lakeview dashboard.

Target: the "Platform Reliability & Observability" dashboard
(ID 01f1f141b3f016788ef4fe6ee7497536) in workspace 7474654746348484.
Run this FROM the target workspace's context (host + token with edit rights
on that dashboard). It performs an additive, idempotent, in-place update:

  1. EXPORT the current dashboard by ID (Lakeview API) and write a timestamped
     backup of its serialized JSON + etag (rollback = re-apply that backup).
  2. MERGE the widget pack: adds one page "Redis Observability" and the
     redisobs_* datasets it needs; asserts every existing dataset/page/filter/
     widget is preserved verbatim. Uninstrumented sections render honest
     "N/A — Not Instrumented" text widgets (never fabricated values).
  3. PATCH the merged dashboard back under the exported etag (fails safely if
     someone edited the dashboard in between).
  4. RE-READ the dashboard and verify the page landed.

The script never provisions resources, never touches GKE, and never creates a
new dashboard — the dashboard ID is fixed and the PATCH preserves it.

Usage:
  export DATABRICKS_HOST=https://<target-workspace-host>
  export DATABRICKS_TOKEN=<personal access token>

  # Preview only (writes merged JSON to a file, does NOT patch):
  python apply_pack.py --bindings bindings.json --dry-run --out preview.json

  # Apply for real (backup is written automatically):
  python apply_pack.py --bindings bindings.json

  # Rollback to the state captured in a backup file:
  python apply_pack.py --restore backup-<id>-<ts>.json

Standard library only. Python 3.9+.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from typing import Any, Dict

import pack_lib

DEFAULT_DASHBOARD_ID = "01f1f141b3f016788ef4fe6ee7497536"
API_BASE = "/api/2.0/lakeview/dashboards"


def _die(msg: str) -> None:
    print(f"ERROR: {msg}", file=sys.stderr)
    sys.exit(1)


def _api(host: str, token: str, method: str, path: str, body: Dict[str, Any] | None = None) -> Dict[str, Any]:
    url = host.rstrip("/") + path
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("Authorization", f"Bearer {token}")
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req) as resp:
            payload = resp.read()
            return json.loads(payload) if payload else {}
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", "replace")
        _die(f"HTTP {exc.code} on {method} {path}: {detail}")
    except urllib.error.URLError as exc:
        _die(f"cannot reach {url}: {exc}")
    return {}  # unreachable


def _get_dashboard(host: str, token: str, dashboard_id: str) -> Dict[str, Any]:
    resp = _api(host, token, "GET", f"{API_BASE}/{dashboard_id}")
    serialized = resp.get("serialized_dashboard")
    if not serialized:
        _die(
            f"dashboard {dashboard_id} returned no serialized_dashboard — "
            "check the ID and that it exists in THIS workspace."
        )
    try:
        parsed = json.loads(serialized)
    except json.JSONDecodeError as exc:
        _die(f"dashboard export is not valid JSON: {exc}")
    return {
        "serialized": parsed,
        "raw": serialized,
        "etag": resp.get("etag", ""),
        "display_name": resp.get("display_name", ""),
        "dashboard_id": resp.get("dashboard_id", dashboard_id),
    }


def _patch(host: str, token: str, dashboard_id: str, serialized: str, etag: str) -> Dict[str, Any]:
    body: Dict[str, Any] = {"serialized_dashboard": serialized}
    if etag:
        body["etag"] = etag
    return _api(host, token, "PATCH", f"{API_BASE}/{dashboard_id}", body)


def main() -> int:
    here = os.path.dirname(os.path.abspath(__file__))
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--dashboard-id", default=DEFAULT_DASHBOARD_ID,
        help="Lakeview dashboard ID (default: the Platform Reliability & Observability dashboard)",
    )
    parser.add_argument("--bindings", help="path to bindings.json (required unless --restore)")
    parser.add_argument("--pack", default=os.path.join(here, "widget-pack.json"))
    parser.add_argument("--host", default=os.environ.get("DATABRICKS_HOST", ""))
    parser.add_argument("--token", default=os.environ.get("DATABRICKS_TOKEN", ""))
    parser.add_argument(
        "--backup-dir", default=here,
        help="where timestamped pre-apply backups are written",
    )
    parser.add_argument("--dry-run", action="store_true", help="write the merged dashboard to --out and exit without patching")
    parser.add_argument("--out", default="merged-preview.json", help="dry-run output file")
    parser.add_argument("--restore", metavar="BACKUP_JSON", help="rollback: restore the dashboard from a backup file")
    args = parser.parse_args()

    if not args.host or not args.token:
        _die("set --host/--token or DATABRICKS_HOST / DATABRICKS_TOKEN")

    current = _get_dashboard(args.host, args.token, args.dashboard_id)
    print(f"exported dashboard {current['dashboard_id']} ({current['display_name']!r}), etag={current['etag']!r}")

    if args.restore:
        backup = pack_lib.load_json(args.restore)
        if backup.get("dashboard_id") not in (None, args.dashboard_id):
            _die(f"backup is for dashboard {backup.get('dashboard_id')}, refusing to restore onto {args.dashboard_id}")
        restored = _patch(
            args.host, args.token, args.dashboard_id,
            backup["serialized_dashboard"], backup.get("etag", ""),
        )
        print(f"restored dashboard from {args.restore}: {restored.get('etag', '(no etag returned)')}")
        print("VERIFY in the UI that the Redis Observability page is gone and the prior state is back.")
        return 0

    if not args.bindings:
        _die("--bindings is required (start from bindings.example.json)")
    pack = pack_lib.load_json(args.pack)
    bindings = pack_lib.load_json(args.bindings)

    expected_id = pack["dashboard"]["dashboard_id"]
    if args.dashboard_id != expected_id:
        _die(f"pack targets dashboard {expected_id}; refusing to apply to {args.dashboard_id}")

    merged, summary = pack_lib.merge(current["serialized"], pack, bindings)
    leftovers = pack_lib.placeholder_leftovers(merged)
    if leftovers:
        _die(f"unresolved {{TELEMETRY_VIEW}}/{{KAFKA_EVENTS_TABLE}} placeholder in live datasets: {leftovers}")

    merged_str = json.dumps(merged, ensure_ascii=False)

    print(json.dumps(summary, indent=2, sort_keys=True))

    if args.dry_run:
        with open(args.out, "w", encoding="utf-8") as fh:
            json.dump(merged, fh, indent=2, ensure_ascii=False)
        print(f"DRY RUN — wrote merged dashboard to {args.out}; nothing was patched.")
        return 0

    stamp = time.strftime("%Y%m%d-%H%M%S")
    backup_path = os.path.join(args.backup_dir, f"backup-{args.dashboard_id}-{stamp}.json")
    with open(backup_path, "w", encoding="utf-8") as fh:
        json.dump(
            {
                "dashboard_id": args.dashboard_id,
                "display_name": current["display_name"],
                "etag": current["etag"],
                "serialized_dashboard": current["raw"],
                "created": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
                "note": "pre-apply backup for rollback: python apply_pack.py --restore <this file>",
            },
            fh, indent=2, ensure_ascii=False,
        )
    print(f"backup written: {backup_path}")

    patched = _patch(args.host, args.token, args.dashboard_id, merged_str, current["etag"])
    print(f"patched: new etag={patched.get('etag', '(none returned)')}")

    after = _get_dashboard(args.host, args.token, args.dashboard_id)
    page_names = [p.get("name") for p in after["serialized"].get("pages", [])]
    if pack_lib.PACK_PAGE_NAME not in page_names:
        _die("post-apply verification failed: Redis Observability page missing after patch")
    page = next(p for p in after["serialized"]["pages"] if p["name"] == pack_lib.PACK_PAGE_NAME)
    na_text = sum(1 for w in page.get("layout", []) if "multilineTextboxSpec" in w.get("widget", {}))
    print(
        "post-apply verification: page present; "
        f"{na_text} text widget(s) on it (static + N/A sections). "
        "Open the dashboard, review the Redis Observability page, then publish if it looks right."
    )
    print(
        "NOT YET OPERATOR-VERIFIED: the update counts as verified only after you have "
        "checked the page renders correctly (and that live widgets show real data only "
        "where you confirmed the series exist)."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
