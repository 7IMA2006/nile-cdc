# ADR 0001: local atomic state/checkpoint, not global exactly once

Status: accepted for this laboratory scope.

Decision: source state + outbox commit together; target state + checkpoint commit together. Source/target are separate SQLite DBs; there is no distributed atomic commit. Target BEGIN IMMEDIATE serializes replicators. Source events are retained from sequence 1. Version tombstones preserve delete/recreate order. Poison events stop a full batch instead of skipping unknown state.

Alternatives: WAL/log CDC captures direct SQL changes but requires an actual connector and database-specific recovery protocol. A broker improves decoupling but adds operational failure modes not implemented here. Two-phase commit would couple availability and is not implied by two SQLite transactions. A shared DB would hide the delivery boundary this project is testing.

Consequences: replay-safe target state, no guarantee for external effects. Lost responses after target commit can undercount successful applies in process-local counters; persisted checkpoint is authoritative. Source restoration can invalidate a newer target, so inspect and rebuild a fresh target rather than editing offsets. Full retention/storage growth remains an explicit limitation.
