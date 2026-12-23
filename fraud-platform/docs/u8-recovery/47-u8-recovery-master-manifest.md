# 47-u8-recovery-master-manifest.md (2026-12-23)

Single governance manifest for the U8 recovery workspace. This is the authoritative index:
which file is the MASTER EXECUTOR, which files are executables / tests / patch artifacts /
backups / transcripts, the versioning and approval rules, and the pending B2 integration
proposal. Created per user directive 2026-12-23: ONE versioned master recovery executor with
modular stages; no per-phase standalone scripts; reuse validated artifacts; never overwrite an
approved version without backup + hash verification.

## 1. Master executor designation (RC-007 / cluster-remediation lineage)

- CURRENT MASTER EXECUTOR: `43-u8-rc007-executor-rev41.sh` (rev41, 344 lines)
  - sha256 `7a4615a257606ac1ff1b6de913acf884edb2fddc1692996d91282f2c41c96d57`, assetId 2133995079685817
  - Modular stages P1-P4, invoked ONE per run: `bash 43-u8-rc007-executor-rev41.sh <P1|P2|P3|P4> [patchdir]`
  - Every invocation runs full STEP 0 preflight: E1 STS account exact-match gate, E2 EKS endpoint
    equality gate, generator replicas==0, executables, RBAC, all 4 patch hashes, all 4 targets.
  - AUDITED AND APPROVED-READY (ownership audit complete 2026-12-22; 54/54 offline tests PASS).
- PAIRED TEST SUITE (master): `44-u8-rc007-executor-rev41-offline-tests.sh`
  - sha256 `f1487d423347a5e92f5cf932ad03c412ca4dd3583d50714033536195bb34ad07`, assetId 2133995079685818
- LINEAGE (all immutable, superseded, never deleted or modified):
  - `37-u8-rc007-executor-p1-p4.sh` -> `38-...-p1-p4.sh` -> `39-...-rev39.sh` (rejected: 3 comparison defects)
    -> `40-...-rev40.sh` (user-rejected for execution: 4 corrections) -> `43-...-rev41.sh` (master)
  - Superseded test suite: `42-u8-rc007-executor-rev40-offline-tests.sh` (38/38 PASS, retained)
- NEXT REVISION (when approved): `48-u8-rc007-executor-rev42.sh` + `49-u8-rc007-executor-rev42-offline-tests.sh`
  (numbers reserved). A new revision is a NEW FILE; prior revisions are never edited or overwritten.

## 2. Approved standalone artifacts (retained by explicit user instruction, NOT duplicated)

- `45-u8-redis-crashloop-readonly-investigation.sh` - Redis Phase A, read-only API investigation
  (kubectl get/describe/logs only). sha256 `96f49b1ae720b0be33b5be8689f72f0c2e38cb2b11aec0c3112961581e920dd4`, assetId 2493641515383326.
- `46-u8-redis-b1-readonly-volume-inspection.sh` - Redis Phase B1 (APPROVED, B1 ONLY), temporary
  diagnostic pod with redis-data PVC strictly readOnly:true, read-only verified BEFORE inspection,
  numeric UID/GID + permissions + AOF read-only integrity, pod deleted after, invariants asserted.
  sha256 `2c38f2e303eff58ef1634c25eb85b1d2a215167243c82523f3d42780f39b5ee9`, assetId 51424927499125.
  B1 artifact is FINAL - no alternative B1 script may be created. Future Redis recovery stages go
  into the master executor lineage (see section 5).

## 3. Active patch artifacts (hash-pinned in rev41 STEP 0 EXP table)

| Patch file | sha256 | Stage | Notes |
| --- | --- | --- | --- |
| 31-u8-postgres-exporter-image.patch.yaml | d6aea12205f868fbefb4fbe0a2f7ca4845a83a66323dee4024be5915ee81a561 | P1 | image underscore->hyphen. DURABILITY: overlay v4 does NOT carry this fix - an overlay v5 entry is REQUIRED before any future kustomize apply, else the base underscore image is re-applied |
| 29-u8-node-exporter-args.patch.yaml | e8dbf7effd3382810828333cb9eac8d47a55ff208312040ea2646ea3dfdbbfe1 | P2 | command->args (exact 3 flags) |
| 40-u8-worker-prom-multiproc-v2.patch.yaml | fc4ae138c83525dbe7fa0b7f9bf2c6c5a5d58573167efac1d4ba838d42ed24e0 | P3 | SUPERSEDES 25; emptyDir + fsGroup 10001 |
| 41-u8-beat-tmp-v2.patch.yaml | 12fbdbfd718146c660a3688b5fccb03aa51b5c744b2fac7b57a3a5475d22223a | P4 | SUPERSEDES 26; emptyDir /tmp + fsGroup 10001 |

Excluded from RC-007 scope (STANDING): 32/33/34 (init-chown approach, withdrawn) and Kafka
patches 32-series/Prometheus/Grafana fsGroup patches 24/27/28 (withdrawn per file 35). Kafka,
PVC/PV ownership, and secrets remain untouched by the executor lineage.

## 4. Full workspace classification (50 files; sha256 verified 2026-12-23)

EXECUTABLES (cluster-acting; run from user WSL only; this Genie session has no kubectl/AWS):
- ACTIVE MASTER: 43 (rev41) | APPROVED STANDALONE: 45 (Phase A), 46 (Phase B1)
- LINEAGE/SUPERSEDED: 37, 38, 39, 40 (rev40)
- HISTORICAL READ-ONLY COLLECTORS (superseded, retained for audit): 04, 08, 23

TESTS: 44 (rev41 battery, 54/54 PASS - CURRENT), 42 (rev40 battery, 38/38 PASS - superseded)

PATCH ARTIFACTS: ACTIVE: 29, 31, 40-v2, 41-v2 (pinned above) | SUPERSEDED: 25 (by 40-v2), 26 (by 41-v2)
| WITHDRAWN: 24, 27, 28 (fsGroup), 32, 33, 34 (init-chown) | HISTORICAL TEXT PATCHES: 02, 06-kraft-fix.patch

REFERENCE CONFIGS (docs of intent, not applied by the executor): 01, 06-11-kafka-kraft-fixed.yaml,
15-u8-kafka-11-corrected.yaml, 15-u8-overlay-corrected.yaml, 21

REPORTS / DECISION RECORDS (md): 05, 07-postfix-live-diagnosis, 09, 10, 11, 12, 13, 14, 16, 17,
18, 19, 20, 22, 30, 35, 36

EVIDENCE (read-only captures): 03-exporter-ecr-mirror.txt, 07-u8-kafka-postfix-evidence.txt

MANIFEST: 47 (this file)

BACKUPS: NONE EXIST. No approved file has ever been overwritten - every revision is a new file.
If a replacement ever becomes unavoidable: (1) copy the original to `<name>-bak-<sha8 first 8>`,
(2) verify BOTH sha256 values against this manifest, (3) only then replace, (4) record the
backup here with its hash and the reason.

TRANSCRIPTS: NOT stored in this workspace. Each executable writes its own per-execution audit
transcript log at runtime in the WSL working directory, timestamped, one per ACTUAL execution:
- 40 -> 40-executor-transcript-<ts>.log | 43 -> 43-executor-transcript-<ts>.log
- 45 -> 45-redis-readonly-transcript-<ts>.log | 46 -> 46-redis-b1-transcript-<ts>.log
Transcripts are pasted/attached back into the session for adjudication and archived by the user.

## 5. Governance rules (binding for all future work in this workspace)

R1. Before creating ANY new script: check whether the current master executor can safely
    accommodate the new stage as a modular, approval-gated stage. Standalone scripts are allowed
    ONLY for structurally incompatible work (e.g., 45/46 predate this rule and are retained).
R2. No duplication: never create alternative copies, variants, or parallel versions of an
    existing validated script. Improvements = next revision in the master lineage.
R3. One master executor, versioned: `NN-u8-rc007-executor-revNN.sh`, stages invoked explicitly,
    one stage per execution, full global preflight on every invocation.
R4. Every executor revision ships with its paired offline test suite; the full battery (prior
    controls retained + new controls) must PASS before the revision is delivered.
R5. Approved versions are immutable. Never overwrite; supersede with a new numbered revision.
    Backup + dual hash verification is mandatory if replacement is ever unavoidable (section 4).
R6. Per-execution audit transcripts are separate per run (section 4, TRANSCRIPTS).
R7. Identity gates E1/E2 (exact STS account; exact EKS endpoint), fail-closed preflight,
    jq-structural comparisons, and the no-rollback/no-improvise STOP discipline are inherited
    by every new revision and every new stage.
R8. New risky stages (any stage that mutates cluster state beyond the already-approved P1-P4
    scope) require: explicit user approval recorded in this manifest + a second explicit
    argument-level confirmation in the invocation (dual gating) + encoded pre-state evidence
    preconditions (fail closed if live state does not match approved evidence).

## 6. STAGE B2 - INTEGRATED INTO MASTER EXECUTOR REV42 (PREPARED, NOT EXECUTED)

B1 EVIDENCE (user-supplied from completed B1 execution, 2026-12-23):
- PVC redis-data, mount /data; ownership root:root (0:0), permissions 0755
- Redis runs as UID 999; NO appendonlydir, NO AOF artifacts on the volume
- B1 read-only mount verification passed; temporary B1 diagnostic pod deleted (NotFound verified)
- Root cause confirmed: root-owned /data + non-root Redis (999) cannot create /data/appendonlydir.

REV42 (B2 integrated per R1-R8 - NO standalone script):
- MASTER EXECUTOR REV42: 48-u8-rc007-executor-rev42.sh (533 lines)
  sha256 1262278dec6419a841f781537977d2f15356659d20ef3d8db3fb1b8a56b84b44, assetId 51424927499127
  = rev41 + STAGE B2. P1-P4 helpers, preflight, stage bodies, dispatch arms are BYTE-IDENTICAL to
  rev41 (proven by suite 49 B2.1-B2.3; only dropped lines vs rev41 are the 4 intended renames:
  usage echo, header usage, transcript prefix 48-executor-transcript-, validation arm +B2).
- PAIRED TEST SUITE: 49-u8-rc007-executor-rev42-offline-tests.sh (282 lines)
  sha256 fbf5f5b4d34c089f9c57c2d2a3e352244a0a5852109376fba46372ba2601a225, assetId 51424927499128
  = FULL rev41 battery retained (54 controls) + 23 B2 controls = 77/77 PASS (draft and shipped
  copies; bash -n clean).
- B2 APPROVED SCOPE: exactly ONE 'chown 999:999 /data' - single path, NON-recursive - via a
  temporary fix pod (fraud-platform-redis-data-fix-b2, node-pinned, restartPolicy Never, root
  viewer, NO fsGroup) mounting the EXISTING PVC redis-data writable (the ONLY approved write).
  Fail-closed pre-state verification against B1 evidence (uid/gid 0:0, mode 0755, no
  appendonlydir) BEFORE the chown; post-state verification (999:999, mode unchanged, top-level
  inventory unchanged); 8 abort exits; fix-pod deletion with NotFound confirmation; PVC
  uid/phase/volumeName + PV phase + deployment uid/spec invariant assertions; generator-zero
  E3 gate; informational 120s recovery observation (no deployment patch/restart issued - kubelet
  restarts the crashlooping pod automatically).
- HARD PROHIBITIONS (enforced structurally): no PVC/PV delete/recreate/format; no fsGroup
  change; no recursive chown; no chmod; no unrelated path modification; no Redis deployment
  patch/restart; no data deletion.
- DUAL GATING per R8: invocation 'bash 48-u8-rc007-executor-rev42.sh B2 [patchdir]
  <b2-approval-token>'. Approval token: B2-U8-REDIS-999-APPROVAL-47 (embedded once in rev42,
  behavioral-tested: wrong/no token -> exit 2 with NO cluster call; token gate precedes STEP 0).
  APPROVAL STATUS: NOT YET APPROVED FOR EXECUTION. The token is a guard against accidental
  invocation; it becomes valid ONLY on the user's explicit B2 approval in the session. Rev42
  ships with global preflight (E1/E2 identity gates) running identically for every stage.

REV43 (user-directed, read-only-safety-review fixes ONLY - supersedes 48/49 as the B2
executor candidate; 48/49 retained unmodified per R5):
- MASTER EXECUTOR REV43: 50-u8-rc007-executor-rev43.sh (565 lines)
  sha256 76712a577d3b8fb292c8ad955811a28444339d0c89983b9e0ea86c4741aa983f, assetId 51424927499129
  = rev42 + exactly TWO cleanup-hardening fixes from the read-only B2 safety review:
  FIX G1: b2_cleanup verifies NotFound deletion on EVERY path (success, abort, ERR trap):
    delete --wait then a 12x5s get loop; confirmed deletion resets B2_POD_CREATED; a
    still-present pod emits a loud WARNING instead of the old silent 'attempted'.
  FIX G2: stage_b2 installs b2_onerr ERR trap + b2_onexit EXIT/INT/TERM traps (idempotent,
    B2_POD_CREATED-flagged) - SIGINT/SIGTERM/kill between pod creation and cleanup can no
    longer orphan the fix pod. Traps installed INSIDE stage_b2 only; P1-P4 unaffected
    (global trap unchanged, exactly once).
  All else byte-identical to rev42 (transcript prefix 50-executor-transcript-, usage renames
  only). Token value UNCHANGED: B2-U8-REDIS-999-APPROVAL-47. PREPARED ONLY - NOT EXECUTED.
- PAIRED TEST SUITE: 51-u8-rc007-executor-rev43-offline-tests.sh (308 lines)
  sha256 06dc82bf1e218d21abf7645b1ac57c5d959a98179c8dc3e633bc9491893123dc, assetId 51424927499130
  = full rev41 battery (54) + B2/rev42 controls (23) + rev43 controls (15, incl. byte-preservation
  vs rev41 AND rev42: helpers + all four stage bodies; drop-set audits: 4 vs rev41, 6 vs rev42,
  all intended edits only; G1/G2 controls B2.21-B2.29) = 92/92 PASS on draft AND shipped copies.

## 7. Change log

- 2026-12-23: manifest created; master executor designated (rev41); 45/46 classified as retained
  standalone approved artifacts; all 50 workspace files hashed and classified; B2 integration
  proposed (pending B1 evidence + explicit approval).
- 2026-12-23 (later): B1 completed by user (evidence recorded in section 6). B2 INTEGRATED into
  master executor rev42 (48) + paired suite (49) per R1-R8; 77/77 offline tests PASS; P1-P4
  proven byte-identical to rev41; approval token issued, B2 NOT executed (pending explicit
  user approval). No live cluster changes made.
- 2026-12-23 (final): read-only B2 safety review of rev42 found 2 minor cleanup gaps (G1
  NotFound not verified on failure paths; G2 ERR-only trap, no EXIT/INT/TERM). User directed
  Rev43 with ONLY these two fixes; prepared as 50/51 per R5 (48/49 retained unmodified);
  92/92 offline tests PASS; B2 still NOT executed - pending user review of Rev43, then
  explicit approval to activate the token.
- 2026-12-23 (Prometheus B1): read-only code review of rev11 completed (section 8).
  1 LOW fail-safe finding (rm missing from the in-pod tool preflight - no false PASS
  possible); no blocking defects. Verdict REVIEW PASS - awaiting separate user approval
  to execute the Prometheus B1 inspection. No files created, no script changes, no
  cluster access, P1 not executed.
- 2026-12-23 (Prometheus B1, registration): user approved P1 execution; this Genie
  session cannot execute it (verified: no aws, no kubectl, no kubeconfig - cluster-
  acting executables run from user WSL only). At user request rev11 was saved to the
  workspace as 52-u8-pgb1-prometheus-inspect-rev11.sh (folder previously 51 files,
  none for Prometheus B1). Initial write had 7 quote/backslash drift lines (40,348
  bytes) caught by byte-comparison; corrected via 6 count-asserted patches; final
  copy byte-identical to the validated rev11 (sha256 22e0b07f...d2d2e, 642 lines /
  40,334 bytes, bash -n clean). No script content change. P1 approved but NOT yet
  executed (user to run from WSL); P2 not designed, separate approval required.

## 8. Prometheus B1 rev11 read-only code review (2026-12-23)

Reviewed artifact: pg-b1-prometheus-inspect-rev11 (PROMETHEUS B1), 642 lines / 40,334
bytes, sha256 22e0b07f5e49eed36a15bf267eaf28b8542327c1225ac1b354863d53ea9d2d2e. The
authoritative bytes are registered in this workspace as file 52 (52-u8-pgb1-
prometheus-inspect-rev11.sh, saved 2026-12-23 at user request; byte-verified
identical: 642 lines / 40,334 bytes / sha256 22e0b07f...d2d2e, bash -n clean).
Review method:
READ-ONLY - no AWS/kubectl/Kubernetes/cluster operations, no P1 execution, no new files,
no script changes. Verification actually run: sha256 re-verified byte-identical to the
copy that passed the full offline battery (C1-C9, C-probe structural audit, U1-U11 unit
tests, run 2026-12-23); host bash -n and in-pod sh -n re-run clean; all structural audits
re-run in-memory.

Verdict: REVIEW PASS - ready for separate human execution approval.

Findings (severity / location / evidence / recommendation):
- LOW (non-blocking): `rm` is missing from the in-pod tool preflight. Location: in-pod
  script tool-check loop `for c in sh ls head stat grep touch` (host script, in-pod
  command block); rm is used at two abort sites (host lines 429 and 442, `rm -f
  "$PROBE"` in the writable-volume FATAL paths). Evidence: command enumeration re-run
  on the exact reviewed bytes - external commands used in-pod are grep/head/ls/rm/stat/
  touch; the loop checks all but rm. Fail-safe: an rm failure there is caught by the
  post-removal -e/-L verification (prints PROBE REMOVAL FAILED - REPORT) and the abort
  still exits 23; no false PASS is possible and no pre-existing object can be affected
  (the exit-24 pre-existence guard precedes any write). Recommended correction (FUTURE
  revision ONLY - not applied, this was a read-only review): add rm to the loop plus a
  fatal guard, mirroring the existing guards.
- No other defect found. All ten reviewed safety points verified PASS with evidence:
  (1) unique per-run probe path /prometheus/.pgb1-ro-probe-<RUN_ID> (host-expanded at
  heredoc time, the only unescaped variable on that line); collision detection covers
  files and symlinks including dangling ones ([ -e ] || [ -L ] -> abort exit 24 BEFORE
  any touch, object never touched/removed); cleanup ownership gated by PROBE_MINE (both
  rm sites lie within 4 lines of a PROBE_MINE=1 creation marker, each followed by an
  -e/-L removal verification; end-of-run probe-state check reports but never removes a
  foreign object). (2) See LOW finding above for rm; ls/head/stat/grep/touch all
  pre-checked with fatal guards. (3) A pre-existing file or symlink aborts exit 24
  untouched; cleanup can only remove a probe this run created. (4) TOCTOU window between
  the -e/-L check and the touch exists but requires a concurrent actor to create exactly
  the RUN_ID-derived path; consequences confined to an already-FATAL writable-volume
  scenario (touch never truncates); no shell-level exclusive-create exists - accepted
  residual risk. (5) PVC/PV/Prometheus Deployment/Beat full-canonical jq -cS snapshots,
  11 exact pre/post equality gates each || die (8 full .spec captures), comparisons run
  after verified cleanup. (6) Redis 1/1, Worker 2/2, Kafka STS fraud-platform-kafka 3/3
  asserted pre AND post (desired AND ready); generator==0 triple-gated (E3 + jq
  structural pre + final GEN2); Beat uid + full .spec invariant compared, never touched.
  (7) /proc/mounts ro-flag parsed BEFORE inspection (exit-22 abort on non-ro); negative
  write test on the volume itself must fail, EROFS classified, other wordings degrade to
  WARNING (never false PASS); F1 readOnly:true at source AND mount; F2 verifies the 8/8
  API-admitted hardened spec. (8) Deletion is an HTTP DELETE carrying DeleteOptions
  preconditions.uid (server-enforced, 409 on mismatch) via kubectl proxy, preceded by
  run-marker + live-UID same-object ownership proof (foreign pod never deleted), with
  the F3 200-response uid cross-check and the exact NotFound verification loop (API
  errors never count as success); no kubectl delete exists anywhere. (9) set -Eeuo
  pipefail; EXIT/INT(130)/TERM(143) traps; B1_POD_CREATED flag set BEFORE create
  (lost-create covered); 6 unguarded command-substitution captures all adjudicated safe
  (b1_get_pod_state echo paths return rc0; CPCOUNT printf|wc E0-preflighted); on_exit
  forces RC=1 on cleanup failure; three-way result classification (COMPLETED exit 0 /
  COMPLETED WITH GAPS in-pod exit 4 + phase Failed + CS=4, host exit 0 /
  INSPECTION FAILED host exit 1). (10) Assumptions and residual risks recorded below.

Accepted residual risks / assumptions (no correction required):
- Interruption between a successful touch and its rm (writable-FATAL path only) could
  leave the probe file; it is reported and the run aborts (exit 23).
- EROFS detection relies on the standard 'Read-only file system' wording; the mount
  ro-flag and the F2 API-admitted readOnly spec remain the authoritative proof.
- jq is a hard E0 prerequisite (presence and function checked). The script has no
  shebang - it must be run explicitly via bash.
- Concurrent external mutations (e.g. an HPA scaling the Prometheus Deployment) between
  the pre and post canonical snapshots cause a fail-closed abort - safe, but the run is
  blocked.
- Workload names are hardcoded from validated evidence; mismatch fails closed
  pre-creation.
- The WITH-GAPS outcome is detectable only as phase=Failed + container exit code 4; an
  unreadable exit code is conservatively classified INSPECTION FAILED.
