# Local operations and failure drill

```bash
python -m nile_cdc.operations status --source /tmp/retail-source.db --replica /tmp/retail-replica.db
python -m nile_cdc.operations backup --input /tmp/retail-replica.db --output /tmp/replica-backup.db --max-seconds 30
```

Status is read-only and refuses nonexistent paths instead of creating empty databases. It reports event highwater/checkpoint/lag and counts, not business payloads. Source/target snapshots are separate; changing traffic can make counts briefly disagree. Use `reconcile` at a common highwater for actual state comparison.

Backup uses SQLite online backup, exclusive destination creation, mode 0600 and integrity check. Timeout/failure deletes the incomplete destination. Deadline is cooperative between backup steps; source schema reads have their own 5s lock wait and filesystem/integrity stalls are not hard bounded. No compression, encryption, retention or off-machine recovery service. Protect directories; only successful return makes a backup complete.

Stop writers/replicators before restoring files. A **replica-only** backup can catch up from the retained original source outbox. A **source-only** restore behind a newer replica is rejected as regressed history; create a fresh replica and replay the restored source. Never copy only a live `.db` while ignoring WAL state. Never run original and restored writers as if they were one authoritative source. If a source is restored and rewritten to the same highwater, the checkpoint anchor can detect boundary changes but not all coherent historical tampering; full reconciliation and operator ownership still matter.

Poison schema/checksum/gap stops the whole batch without advancing checkpoint. Preserve evidence, inspect the original event, fix the authorized source workflow or rebuild a new pair. Do not skip events by editing checkpoint. Outbox pruning and online schema migrations are intentionally unsupported.

## Measured evidence

`evidence/uci-retail-replay.json` is one actual full-source run. `uci-retail-replay-restart.json` is a second run on the same DBs with zero new applies. `uci-batch-comparison.json` compares three batch sizes using a retained 23,796-event source and fresh replicas, and reopens an actual replica backup for reconciliation. It records real local timings, not a controlled benchmark: cache warming, workload order and machine effects are not isolated. No QPS, production p99, capacity, cloud price or SLA is inferred.

CI uses small authored fixtures, real process-death tests and synthetic demo on three Python versions. Full public dataset runs are evidence committed separately, not silently downloaded on every CI run. Build/install uses setuptools; `pip install .` and `python -m ...` are supported. No network service is exposed.
