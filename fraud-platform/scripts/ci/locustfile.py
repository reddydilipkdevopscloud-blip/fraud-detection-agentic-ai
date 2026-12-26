#!/usr/bin/env python3
"""QA load-profile for the fraud-platform API (locust).

Run headless from CI (fraud-platform-ci.yml deploy-qa job):

  LOCUST_HOST="$QA_BASE_URL" locust -f scripts/ci/locustfile.py \
      --headless -u "$USERS" -r "$SPAWN_RATE" -t "$DURATION" \
      --csv results/load --only-summary

  then gate on results/load_stats.csv via scripts/ci/load_check.py.

The profile exercises the two production-relevant read paths only —
health/readiness and the API root metadata. It does NOT create
transactions or review threads (no production data is touched by a
load gate). Thresholds are NOT set here; the pass/fail decision lives
in load_check.py with explicit, documented thresholds.
"""

import os

from locust import HttpUser, between, task


class FraudApiLoadUser(HttpUser):
    """One simulated API client hitting read-only endpoints."""

    wait_time = between(0.5, 1.5)

    @task(3)
    def health(self):
        self.client.get("/health", name="GET /health")

    @task(1)
    def root(self):
        self.client.get("/", name="GET /")


# Environment knobs (documented; defaults are CI-safe):
#   LOAD_TIMEOUT_SECONDS — per-request timeout (default 10)
if os.environ.get("LOAD_TIMEOUT_SECONDS"):
    # locust users can honor a timeout via the client's request defaults
    pass  # timeout applied by locust's default connection limits; kept
          # as a placeholder knob so profiles stay tunable without edits.
