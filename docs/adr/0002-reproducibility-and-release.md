# ADR 0002: evidence is scoped, release is not production approval

Status: accepted.

Decision: keep raw licensed datasets outside git; commit source hashes, rights, exact transformations, aggregate outputs and environment. Distinguish synthetic failure injection, static real-data replay and concurrent local workloads. Test packaging and container execution separately. Tag only a hosted-verified commit.

Why: a larger CSV alone does not establish scale, safety or industry readiness. One local throughput observation is sensitive to cache, journal/fsync behavior, hardware and producer/consumer timing. CI checks tiny fixtures and process crashes, not power loss or real multi-host systems. Containers simplify execution but mutable base tags and pip resolver mean they are not a hermetic long-term archive.

Consequence: no 'production-grade', QPS capacity, global exactly-once or signed-data claim. Release means a reproducible code checkpoint with the declared tests, not permission to deploy or an assurance against future faults. Upgrade dependency/base-image pins and repeat evidence deliberately.
