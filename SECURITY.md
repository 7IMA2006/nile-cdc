# Security scope

No network API, untrusted plugin execution or runtime third-party Python dependencies. This does not make local data automatically safe. Only trusted operators may access the SQLite files or test hooks. Protect local directories and backups; command-line paths and environment are operator-controlled. No customer source CSV or credentials belong in git.

Checksum pins detect changed reviewed bytes, not malicious content signed by a trusted source. Public-source download has a fixed URL, byte cap and read timeout; it does not execute downloaded files. CSV parsing aggregates bounded numeric fields; it is not a hostile-input sandbox. Storage/history growth is not capped and can exhaust disk. No tenant isolation, encryption, authenticated provenance or production access control exists.

CI uses read-only repository permissions and pinned action commits. The free Python base image and pip build/test toolchain still require maintenance; runtime stdlib includes SQLite/OS supply-chain risk. Container runs as nonroot; container isolation is not a security audit. Findings should include a reproducible minimal case without private data or credentials. Do not claim a vulnerability-free system from one scanner run.
