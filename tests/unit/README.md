# tests/unit

Pure Python tests: no network, no database. Run in well under a second.

- `test_youtube_client.py`: quota counting, the per-run cap, retry and fail-fast rules, batching, key never in errors
- `test_backfill_resume.py`: budget stops, resume from the saved page token, crash mid-page, YouTube quota errors
- `test_seeds_and_landing.py`: seed validation, JSONL landing files, pruning

The fake API (`tests/sample_data.py`) replaces only the network; the real client code runs.
