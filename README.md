# Nile CDC

A **local data-engineering laboratory** for transactional-outbox change capture, replay-safe analytical replication and state reconciliation. Python standard library + SQLite at runtime. Synthetic demo plus an opt-in, license-stated static public retail replay. Not database-log CDC, not a broker, not production infrastructure.

The useful problem: a process can die between updating an order and recording its change, or between applying that change and advancing a replica checkpoint. This project makes each pair a transaction in its own database and tests what survives a real process exit.

## Architecture

```text
Idempotent command
    |
    v
Source SQLite: [orders + entity versions + outbox + request key] ONE transaction
    |
    | ordered, bounded batch; source snapshot read
    v
Replica SQLite: [orders + tombstone versions + checkpoint] ONE transaction
    |
    +--> lag/checkpoint result (as of batch read)
    +--> same-highwater reconciliation: values AND deleted-entity versions
```

No cross-database atomic transaction is claimed. A source commit can be visible before replica catch-up. Replica writes and checkpoint are atomic within the target, so a retry after an ambiguous commit reads the persisted checkpoint and does not reapply committed events. This is replay-safe **local state application**, not global exactly-once delivery or external side-effect control.

## Run

Python 3.10+; no cloud account, paid service, model weights or data download.

```bash
python -m venv .venv
. .venv/bin/activate
pip install -e '.[test]'
python -m pytest tests -q
python -m nile_cdc.demo --output /tmp/demo-evidence.json

python -m nile_cdc --source /tmp/orders.db --replica /tmp/analytics.db upsert order-1 --amount-cents 12500 --status paid --key request-1
python -m nile_cdc --source /tmp/orders.db --replica /tmp/analytics.db replicate --batch-size 100
python -m nile_cdc --source /tmp/orders.db --replica /tmp/analytics.db reconcile
python -m nile_cdc --source /tmp/orders.db --replica /tmp/analytics.db delete order-1 --key request-2
python -m nile_cdc --source /tmp/orders.db --replica /tmp/analytics.db replicate
python -m nile_cdc --source /tmp/orders.db --replica /tmp/analytics.db reconcile
```

Use fresh, **different** paths. Database role/schema markers reject accidental source/target swapping and unrelated populated databases. CLI initializes a fresh pair; a typo in a path may create an empty DB, so verify paths before work. Upserts are complete replacements, not patches. Amounts are integer cents in one unspecified currency, not floats or a multicurrency finance system. A command key is permanent: reusing it with the same intent returns its original sequence; changing intent fails. Deletes of absent IDs still create versioned tombstones. Recreating an ID increments its version rather than restarting it.

## Failure and recovery contract

| Failure | Behavior verified in tests |
|---|---|
| Process dies after order write, before source commit | Order, version, request key and outbox all roll back |
| Process dies after replica write, before target commit | State and checkpoint both roll back; batch can replay |
| Commit succeeds but response is lost | Retry applies zero already-committed events |
| Two local replicators race | SQLite target write transaction serializes checkpoint advance |
| Poison schema/checksum/version or missing outbox sequence | Whole batch fails; checkpoint does not skip the poison event |
| Wrong source / regressed history / rewritten checkpoint anchor | Replication stops for operator inspection |
| Replica values or deleted-entity versions differ | Same-highwater reconciliation reports mismatch |
| Replica behind source | Reconciliation says `not_comparable`, not a false match |

On an ordinary exception, retain both DBs and fix the actual input or lock issue, then rerun the same command/batch. A poison event intentionally blocks later events: there is no automatic dead-letter skip that loses ordering. On source replacement/restore, use a new replica and retain the complete outbox from sequence 1. Do not manually advance checkpoints or truncate the outbox. There is no online schema migration or snapshot bootstrap in v1.

The checkpoint stores its source event hash anchor. This catches a changed boundary, not arbitrary historical tampering with coherent rewrites. Hashes detect accidental mismatch, not signatures or authenticated provenance. Direct SQL writes to source `orders` bypass the application outbox and are unsupported; reconciliation can catch state divergence, but this is not a trigger or WAL-tail connector.

## Verified evidence

`evidence/local-demo.json` records a seeded 1,000-event synthetic run: 14 batches, rollback injection left no partial target rows, replay applied 0, and final same-highwater reconciliation matched 76 live orders plus tombstone versions. Its elapsed time is a machine-local observation, **not a throughput benchmark or SLO**. The paid balance is synthetic, not revenue or client work. CI runs tests and the real CLI demo on Python 3.10, 3.12 and 3.13; see the Actions tab for actual job status. No badge implies a check that has not run.

Tests cover actual subprocess death (`os._exit`), concurrent source requests/replicators, fixed-seed randomized updates/deletes, idempotency conflict, transactional rollback, contract poison and reconciliation corruption. Generated data has no third-party dataset licensing dependency; no customer data or credentials are included.

## Limits and operational safety

- One host and local filesystem only. SQLite WAL is not a multi-host network-filesystem design. Busy waits are bounded by the configured SQLite connection timeout (5 seconds), with no daemon retry policy.
- Full outbox/request-key/tombstone retention grows without bounds. No pruning, compaction, managed backup/restore service, distributed broker, alerting, authentication or network API.
- Reconciliation reads all rows into memory, so it is bounded by available memory, not a scalable warehouse diff. Integer-cent aggregation does not make this an accounting ledger.
- Checkpoint lag is as of the source read, not a live gauge. Long transactions may delay writers; no capacity, power-loss or disk-corruption guarantee is claimed by these process-crash tests.
- Database files contain order payloads. Protect their directory and backups; file permissions use the operator's environment. Do not put personal data into this demo.
- `hook` is a trusted local test seam, never a remote plugin or untrusted code runner.

## Design references

- SQLite isolation and snapshot reads: https://www.sqlite.org/isolation.html
- SQLite WAL, same-host limitations: https://www.sqlite.org/wal.html
- Transactional outbox and replay/idempotent consumers: https://microservices.io/patterns/data/transactional-outbox.html

These references explain design concepts. This implementation is original portfolio code, not endorsed by those projects. No employer experience, certification, external user adoption or production-readiness claim is made.

## Full retail replay and operator depth

A separate real-data adapter now runs the pinned **UCI Online Retail** source (CC BY 4.0, Daqing Chen attribution) through invoice aggregation, quality quarantine, source outbox, replica batches and reconciliation. Actual run: 541,909 input lines, 2,517 quarantined, 23,796 invoice-derived upserts, exact source/replica state match; restart applies zero. This is **static dataset replay**, not original CDC change history. Cancellation invoices remain separate records, not fabricated deletes; the adapter's `paid` mapping is not payment-settlement evidence. Raw records/customer IDs are not committed.

See [data rights and transformations](docs/DATA.md) and [operations/recovery/measured evidence](docs/OPERATIONS.md). Read-only status, private exclusive online backups and restore/catch-up tests extend the local operator path. Real batch-size timings and backup reconciliation are in `evidence/uci-batch-comparison.json`; no performance/SLO claim. The earlier synthetic-only statement describes the original demo, not this opt-in real-data workload. Runtime remains standard library only.

## Operational release 0.2

After installing test extras, `make check` runs the suite and synthetic demo; `make stress` runs 20,000 commands with four concurrent producers and two replicators, injecting target rollbacks and lost responses. `make retail` downloads/verifies and replays the full real source with repeat-safe keys. Paths in Make targets use `/tmp`; use private persistent paths for anything you need to keep.

`evidence/concurrent-20000.json` contains an actual local run, exact checkpoint and same-highwater value/tombstone match. Process-local applied counters can be lower than the checkpoint because successful commits with injected lost responses are deliberately unobserved. Lag is a source-read snapshot, not fresh wall-clock end-to-end lag. Timings are uncontrolled single runs, not capacity/SLO evidence. Tests also cover invalid workload budgets; transient injected-error counts are schedule-dependent and not test assertions.

Optional isolated demo: `docker build -t nile-cdc-local .` then `docker run --rm --network none --read-only --tmpfs /tmp:rw,noexec,nosuid,size=128m nile-cdc-local`. CI builds and executes this nonroot container separately from Python matrix checks; no Docker daemon was available in the local editing environment. Base images are mutable, not hermetically pinned. See [security scope](SECURITY.md) and [architecture decisions](docs/adr/0001-local-transaction-boundaries.md), including the [release/evidence contract](docs/adr/0002-reproducibility-and-release.md).

Security audit did **not** return clean: the disposable pip-audit tool environment reported filelock/pip findings, and its configured index lacked the proposed filelock fixed version. Full result/environment are in `evidence/security-audit.txt`. These are scanner/toolchain packages, not runtime dependencies of Nile CDC; no blanket vulnerability-free claim is made. CI actions use commit pins and repository read-only permission. Free tooling does not replace independent review or deployment-specific security work.
