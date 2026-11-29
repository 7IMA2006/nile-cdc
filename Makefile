.PHONY: check demo stress retail
check:
	python -m pytest tests -q
	python -m nile_cdc.demo
demo:
	python -m nile_cdc.demo
stress:
	python -m nile_cdc.stress --events 20000 --output /tmp/nile-cdc-stress.json
retail:
	python -m nile_cdc.download /tmp/nile-retail.csv
	python -m nile_cdc.retail --csv /tmp/nile-retail.csv --source /tmp/nile-retail-source.db --replica /tmp/nile-retail-replica.db --report /tmp/nile-retail-report.json
