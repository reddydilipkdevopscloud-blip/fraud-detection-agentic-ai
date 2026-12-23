# U6 Rebuild — Source Recovery Inventory & Verification (2026-12-10)

Governing safeguard: preserve all existing work; no reset/clean/force operations; verify exact
source revision be08cf8 before any edit. ALL CHECKS BELOW PASSED — implementation gate OPEN.

## Repository copies in this workspace (all inventoried, all preserved, none modified)

| Copy | Type | Branch / Revision | Working tree | Action |
| --- | --- | --- | --- | --- |
| fraud-recovery-2/ | durable git clone | main @ b8505eff281eb57a298dcde1a6dc521accd0d84e | CLEAN: 0 modified, 0 untracked, 0 stashes | untouched recovery base |
| repo-inspection/fraud-detection-agentic-ai/ | git clone | integration/dec-2026-transfer @ a5e72e05258304537b5e6d3147751e3c6927c3c9 | 1 known modified file: fraud-platform/tests/integration/test_kafka_consumer.py (pre-existing, preserved); 0 untracked; 0 stashes | untouched |
| home fraud-detection-agentic-ai/ | platform PROJECT (git folder; .git not exposed via FUSE; Repos API returns no listing) | not shell-inspectable | unknown | untouched (read-only attempts only) |
| home fraud-platform/ | non-git working copy, pre-Kafka era (no kafka/, no mlops/ packages) | n/a | untracked by design | untouched |
| backup-fraud-detection-agentic-ai-20261207/ | backup folder (Dec 7) | n/a | n/a | untouched |
| /Repos/fraud-detection-agentic-ai/ | workspace folder, not a usable git checkout from shell | n/a | n/a | untouched |

## Remote verification (git ls-remote, read-only, this session)

- refs/heads/kafka/real-broker-path = be08cf8aaa4c17eff6a43c370e089574b18020fa (exact target)
- refs/heads/main = b8505eff281eb57a298dcde1a6dc521accd0d84e
- refs/heads/deployment/dev = f017113e1d254c3781ff72b217a2ca6c0bb234f1
- refs/heads/integration/dec-2026-transfer = cb339fa3de6754c2b2ae4fe64f8613937526190c
- U6 commits cc9a800 / 3db3637: NEVER PUSHED (confirmed again — remote tip is be08cf8)

## Rebuild base (fresh clone — created NEW, nothing overwritten)

- Path: /Workspace/Users/dilipreddyk.platformengineer@gmail.com/fraud-u6-rebuild
- Branch: kafka/real-broker-path; HEAD = be08cf8aaa4c17eff6a43c370e089574b18020fa (EXACT MATCH)
- Clean tree: 0 modified / 0 untracked / 0 stashes
- U6 files ABSENT in tree (expected — original U6 destroyed by /tmp compute wipes): src/fraud_platform/mlops/, tests/unit/test_retraining.py
- U6 commits ABSENT from history (expected)
- Kafka-branch markers PRESENT: src/fraud_platform/kafka/producer.py, tests/integration/test_kafka_live.py, tests/integration/test_kafka_lifecycle.py, deploy/docker-compose.kafka.yml

## U6 content search (workspace home, notebooks+files+queries, content regex 'retraining')

- 0 results — no partial U6 implementation exists anywhere in this workspace. Rebuild proceeds from
  the preserved design spec only (module/test/wrapper/DAB/docs semantics documented in project memory).

## Rules honored going forward

- No git reset/clean/checkout --force/stash drop; no commits or pushes (not authorized).
- All new U6 work lands in this clone as UNCOMMITTED changes; git status/diff remains the review surface.
- fraud-recovery-2 (main @ b8505ef) stays untouched as the recovery base.
