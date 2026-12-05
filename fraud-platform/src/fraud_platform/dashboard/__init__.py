"""Investigator dashboard (Phase 9): XSS-safe static console.

The console is plain HTML/JS with NO innerHTML anywhere — every dynamic
value renders via createElement/textContent, so no transaction, report,
or comment string can ever inject markup. Served by the main API app
at /console."""

from pathlib import Path

STATIC_DIR = Path(__file__).resolve().parent / "static"
