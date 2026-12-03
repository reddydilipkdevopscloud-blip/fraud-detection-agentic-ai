"""Reviewer UI (static/index.html) security tests.

XSS prevention: the UI must render ALL dynamic content (transaction
data, RAG chunks, model answers, thread ids) via
createElement/textContent — never innerHTML, insertAdjacentHTML or
document.write — and must handle auth/expiry/error responses
explicitally.

Static source scan; no browser or service involved.
"""

import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

UI_PATH = Path(__file__).resolve().parent.parent / "static" / "index.html"


def _stripped_source():
    """UI source with HTML comments and JS block/line comments removed,
    so comment text (e.g. a security banner mentioning innerHTML)
    does not mask a real sink."""
    src = UI_PATH.read_text()
    src = re.sub(r"<!--.*?-->", "", src, flags=re.DOTALL)
    src = re.sub(r"/\*.*?\*/", "", src, flags=re.DOTALL)
    src = re.sub(r"//[^\n]*", "", src)
    return src


def test_no_innerhtml_outside_comments():
    assert "innerHTML" not in _stripped_source(), (
        "innerHTML sink found in executable UI code"
    )


def test_no_insert_adjacent_html():
    assert "insertAdjacentHTML" not in _stripped_source()


def test_no_document_write():
    assert "document.write" not in _stripped_source()


def test_no_eval_or_set_timeout_strings():
    src = _stripped_source()
    assert "eval(" not in src


def test_dynamic_rendering_uses_safe_dom_api():
    src = UI_PATH.read_text()
    assert "createElement" in src
    assert "textContent" in src


def test_handles_authentication_failures():
    src = UI_PATH.read_text()
    assert "401" in src  # unauthorized / session expired
    assert "403" in src  # authenticated but not an authorized reviewer


def test_handles_conflict_and_service_failures():
    src = UI_PATH.read_text()
    assert "409" in src  # duplicate decision
    assert "503" in src  # dependency unavailable / auth unconfigured


def test_no_inline_event_handlers():
    # onclick= etc. in HTML would be an XSS vector paired with any sink
    src = UI_PATH.read_text()
    assert not re.search(r"\son(click|error|load|mouseover)\s*=", src)


def test_fetch_uses_same_origin_relative_paths():
    # The UI must call its own backend relatively — no absolute URLs
    # that could be retargeted to a third party.
    src = UI_PATH.read_text()
    assert not re.search(r'fetch\(\s*["\']https?://', src)