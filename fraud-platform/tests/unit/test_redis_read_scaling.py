"""Unit tests: additive Redis read-scaling support (HA initiative).

Covers the three guarantees of the design:
  1. FRAUD_REDIS_READ_URLS parsing (comma-separated, default empty).
  2. Per-replica health probing sets fraud_redis_replica_reachable to
     1/0 per endpoint — bounded host:port labels, never full URLs.
  3. The platform is UNCHANGED when no replicas are configured: the
     series is absent (never zero — absence means "not deployed",
     zero would mean "deployed and down").

No real Redis is required (the serverless test environment has none);
the broker probe is monkeypatched. Broker/primary behavior itself is
unchanged by this feature and covered by the existing worker/metrics
suites.
"""

from __future__ import annotations

import redis
import pytest

from fraud_platform.api import metrics as api_metrics
from fraud_platform.common.config import Settings


class _FakeRedis:
    def __init__(self, *, fail: bool = False) -> None:
        self._fail = fail

    def ping(self) -> bool:
        if self._fail:
            raise ConnectionError("replica down")
        return True


class TestReadUrlsParsing:
    def test_default_is_empty(self):
        assert Settings().redis_read_urls == []

    def test_comma_separated_env_value(self, monkeypatch):
        monkeypatch.setenv(
            "FRAUD_REDIS_READ_URLS",
            "redis://redis-replicas:6379, redis://other:6379,",
        )
        settings = Settings()
        assert settings.redis_read_urls == [
            "redis://redis-replicas:6379",
            "redis://other:6379",
        ]

    def test_broker_url_unchanged_default(self):
        # the Celery broker stays exactly where it was — the feature
        # NEVER reroutes broker traffic
        settings = Settings()
        assert settings.broker_url == "memory://"
        assert settings.result_backend == "cache+memory://"


class TestReplicaGauges:
    def test_reachable_and_down_replicas_set_1_and_0(self, monkeypatch):
        # gauges persist labels in the module registry — start clean
        api_metrics.REDIS_REPLICA_REACHABLE.clear()

        def fake_from_url(url, **kwargs):
            return _FakeRedis(fail=url.startswith("redis://down"))

        monkeypatch.setattr(redis.Redis, "from_url", staticmethod(fake_from_url))
        api_metrics._update_replica_gauges(
            ["redis://r1.fraud-platform:6379", "redis://down-1:6380"]
        )
        body = api_metrics.render_metrics()
        # bounded labels: host:port only (no scheme, no credentials)
        assert 'fraud_redis_replica_reachable{replica="r1.fraud-platform:6379"} 1.0' in body
        assert 'fraud_redis_replica_reachable{replica="down-1:6380"} 0.0' in body

    def test_no_urls_means_series_absent(self):
        # Absence = no SAMPLE lines. (prometheus keeps emitting HELP/TYPE
        # headers after .clear(), so asserting on the bare family name
        # would fail even with zero samples — headers carry no values.)
        api_metrics.REDIS_REPLICA_REACHABLE.clear()
        body = api_metrics.render_metrics(redis_read_urls=[])
        body2 = api_metrics.render_metrics(redis_read_urls=None)
        assert "fraud_redis_replica_reachable{" not in body
        assert "fraud_redis_replica_reachable{" not in body2

    def test_probe_never_raises_even_without_redis_library(self, monkeypatch):
        import builtins

        real_import = builtins.__import__

        def no_redis(name, *args, **kwargs):
            if name == "redis":
                raise ImportError("no redis in this environment")
            return real_import(name, *args, **kwargs)

        monkeypatch.setattr(builtins, "__import__", no_redis)
        # must be a silent no-op, not a scrape failure
        api_metrics._update_replica_gauges(["redis://r1:6379"])

    @pytest.mark.parametrize("url,label", [
        ("redis://r1:6379", "r1:6379"),
        ("redis://r2", "r2:6379"),
        ("redis://user:pass@r3:6400/2", "r3:6400"),
    ])
    def test_label_is_bounded_host_port(self, url, label):
        assert api_metrics._replica_label(url) == label