.PHONY: setup lint verify up
PY ?= python3.10

setup:   ## venv, dbt and the local BigQuery emulator (checksum verified)
	$(PY) -m venv .venv
	.venv/bin/pip install -q --disable-pip-version-check -r requirements.txt
	.venv/bin/python sandbox/sandbox.py install

lint:    ## SQL and Python style, in seconds; needs no database
	.venv/bin/sqlfluff lint models macros tests
	.venv/bin/ruff check sandbox
	.venv/bin/ruff format --check sandbox

verify: lint  ## everything: lint, then batch 1 -> build -> batch 2 -> build -> prove incremental == full refresh
	.venv/bin/python sandbox/sandbox.py verify

up:      ## keep a sandbox running with both batches built, to explore by hand
	.venv/bin/python sandbox/sandbox.py up
