# tests/integration

Tests against a real Postgres, in a separate `warehouse_test` database (created automatically;
names not ending in `_test` are refused). They prove the guarantees the backfill depends on:

- a page's videos and its checkpoint commit together or not at all
- redoing a page inserts nothing new
- a crash mid-run, then a rerun, ends with every video stored exactly once
- several budget-limited runs add up to one complete backfill

Locally they use the Docker warehouse (`docker compose up -d warehouse`); if Postgres isn't
reachable they are skipped. In CI they run against a Postgres service container.
