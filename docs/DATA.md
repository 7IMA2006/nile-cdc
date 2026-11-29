# Real-data replay, rights and transformations

Primary dataset: https://archive.ics.uci.edu/dataset/352/online%2Bretail
Primary metadata API: https://archive.ics.uci.edu/api/dataset?id=352
Primary CSV: https://archive.ics.uci.edu/static/public/352/data.csv

Attribution: Chen, D. (2015). Online Retail [Dataset]. UCI Machine Learning Repository. https://doi.org/10.24432/C5BW33.
The primary page's HTML License section declares **CC BY 4.0** and links https://creativecommons.org/licenses/by/4.0/legalcode . Data is not relicensed as repository MIT. Source SHA-256 is pinned in `retail.py`; no raw CSV, descriptions, customer IDs or invoice IDs are redistributed in the evidence. Reports contain aggregates, not raw identities. License permission is not a general privacy clearance for unrelated uses.

## Not a historical CDC log

The dataset is a static retail transaction extract, not database changes. This adapter aggregates invoice lines into one local source upsert per invoice and drives the same transactional-outbox path as synthetic commands. This demonstrates ingestion/replication/reconciliation at real-data size. It cannot test original event delivery timing or reconstruct invoice updates/deletes.

`C` invoice prefixes are cancellation records per source documentation. They become **separate** `cancelled` records, not deletion of an invented matching original invoice. Ordinary invoices are mapped to the demo's `paid` status as an adapter convention, not proof that payment settled. `paid_minus_cancelled_pence` is a filtered signed merchandise-value proxy, **not audited revenue, profit, VAT, shipping, refund settlement or a financial ledger**. No currency conversion is performed; source prices are sterling.

Decimal quantity × price products are summed before invoice-level half-even penny rounding. Missing/nonfinite/zero/negative prices and invalid quantities/dates/IDs are quarantined; negative non-cancellation quantities are rejected rather than silently normalized. Duplicate source lines are retained because product/invoice alone is not a unique line ID. Zero/negative prices may have business meaning, so exclusion biases the proxy. Customer/description/country missingness is not grounds for line rejection because these fields are unused. The primary page says no missing values, which should not be read as a validated statement about every raw field.

Observed full source: 541,909 lines; 539,392 accepted, 2,517 quarantined for invalid price; 23,796 aggregate invoices. No invoice exceeded amount bounds. Changes are adapter upserts, and rerunning the exact pinned source uses stable request keys, not duplicate events. Mixing another source hash or synthetic workload into this source DB is refused.

## Reproduce

```bash
python -m nile_cdc.download /tmp/retail.csv
python -m nile_cdc.retail --csv /tmp/retail.csv \
  --source /tmp/retail-source.db --replica /tmp/retail-replica.db \
  --batch-size 1000 --report /tmp/retail-report.json
# Rerun exact same command to check restart; applied_this_run should be zero.
```

Downloader accepts only reviewed bytes, size cap 60 MB, network read timeout 60s; it is not a hard overall deadline or resumable transfer. Primary source updates require deliberate pin review. Hash is measured content identity, not a UCI digital signature. Parser/aggregator holds invoice state in memory; this is not a streaming distributed warehouse.
