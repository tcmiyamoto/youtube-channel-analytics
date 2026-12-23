# YouTube Music Data Pipeline

Daily ELT pipeline that snapshots YouTube music video stats into a Postgres medallion
warehouse (bronze → silver → gold) using Python, Airflow, dbt, and Soda.

Status: Phase 1 (scaffold + API smoke test). Architecture diagram, setup, and findings to come.

## Quick start (Phase 1)

```bash
python3.11 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt
cp .env.example .env   # then add your YOUTUBE_API_KEY
.venv/bin/python scripts/smoke_test.py
```
