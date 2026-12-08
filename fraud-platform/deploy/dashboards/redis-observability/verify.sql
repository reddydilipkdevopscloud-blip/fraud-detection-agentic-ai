-- verify.sql — run in the TARGET workspace (7474654746348484) against your
-- redis_telemetry view BEFORE flipping any bindings section to "live".
-- It answers exactly one question: which Prometheus series actually made it
-- exporter -> GMP scrape -> sync -> view? Anything absent stays "na".

-- 1) What actually arrived in the last 24 hours (the ground truth):
SELECT `series`, `role`, COUNT(*) AS samples, MIN(`ts`) AS first_ts, MAX(`ts`) AS last_ts
FROM `REPLACE_WITH_CATALOG`.`SCHEMA`.`REDIS_TELEMETRY`
WHERE `ts` >= current_timestamp() - INTERVAL 24 HOURS
GROUP BY `series`, `role`
ORDER BY `series`, `role`;

-- 2) Per-series checklist — required series per pack section. A section may
--    go "live" only when every series it lists appears in (1) with fresh
--    samples (last_ts within the scrape interval, not hours stale):
--
--    primary_availability       redis_up (role=primary)
--    replica_availability       redis_up (role=replica) and/or
--                               fraud_redis_replica_reachable
--    replication                redis_master_repl_offset (primary) AND
--                               redis_slave_repl_offset (replica)
--    commands                   redis_commands_processed_total
--    primary_write_throughput   redis_commands_total (label=cmd)
--    memory                     redis_memory_used_bytes AND
--                               redis_memory_max_bytes
--    clients                    redis_connected_clients
--    cache_ratio                redis_keyspace_hits_total AND
--                               redis_keyspace_misses_total
--    evictions                  redis_evicted_keys_total
--    latency                    redis_commands_duration_seconds_total AND
--                               redis_commands_total
--    celery                     fraud_broker_reachable AND
--                               fraud_celery_queue_depth
--    instance_detail            any of the above
--
--    NEVER live (not instrumented by design):
--    replica read distribution   — application read routing is disabled
--                                 (FRAUD_REDIS_READ_URLS unset); replica
--                                 traffic is exporter scrapes + probes only.

-- 3) Label sanity for the per-command sections (cmd labels must be present):
SELECT `series`, `label`, COUNT(*) AS samples
FROM `REPLACE_WITH_CATALOG`.`SCHEMA`.`REDIS_TELEMETRY`
WHERE `series` IN ('redis_commands_total', 'redis_commands_duration_seconds_total')
  AND `ts` >= current_timestamp() - INTERVAL 24 HOURS
GROUP BY `series`, `label`
ORDER BY `series`, `label`;

-- 4) Role sanity — exactly one primary target, N replica targets:
SELECT `role`, `target`, COUNT(DISTINCT `series`) AS series_count
FROM `REPLACE_WITH_CATALOG`.`SCHEMA`.`REDIS_TELEMETRY`
WHERE `ts` >= current_timestamp() - INTERVAL 24 HOURS
  AND `series` = 'redis_up'
GROUP BY `role`, `target`
ORDER BY `role`, `target`;
