"""Focused tests for the shared WorkspaceClient timeout (U7.5.1).

The fraud-detection-serving endpoint scales to zero after ~30 min
idle and its cold start measures 79-105s — longer than the SDK's
default 60s HTTP timeout (a ReadTimeout at 60.05s was observed live in
U7.5). The shared client must therefore be constructed with an
explicit http_timeout_seconds of 180.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import config  # noqa: E402


def test_http_timeout_constant_is_180s():
    assert config.HTTP_TIMEOUT_SECONDS == 180


def test_workspace_client_built_with_180s_timeout(monkeypatch):
    captured = {}

    class FakeConfig:
        def __init__(self, **kwargs):
            captured["config_kwargs"] = kwargs

    class FakeClient:
        def __init__(self, config=None):
            captured["client_config"] = config

    monkeypatch.setattr(config, "Config", FakeConfig)
    monkeypatch.setattr(config, "WorkspaceClient", FakeClient)
    monkeypatch.setattr(config, "_workspace_client", None)

    client = config.get_workspace_client()

    assert isinstance(client, FakeClient)
    # The client was built WITH the explicit 180s timeout config.
    assert captured["config_kwargs"].get("http_timeout_seconds") == 180
    assert isinstance(captured["client_config"], FakeConfig)


def test_workspace_client_is_shared_single_instance(monkeypatch):
    class FakeConfig:
        def __init__(self, **kwargs):
            pass

    class FakeClient:
        def __init__(self, config=None):
            pass

    monkeypatch.setattr(config, "Config", FakeConfig)
    monkeypatch.setattr(config, "WorkspaceClient", FakeClient)
    monkeypatch.setattr(config, "_workspace_client", None)

    first = config.get_workspace_client()
    second = config.get_workspace_client()
    assert first is second
