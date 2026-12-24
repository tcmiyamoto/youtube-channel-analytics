# Findings queries

One file per question in the project brief. These are dbt [analyses](https://docs.getdbt.com/docs/build/analyses):
versioned SQL that uses `ref()` but is never built into a table. The write-up is in the
project README under **Findings**.

Run one (compiles it, then executes it against the warehouse):

```bash
scripts/findings q1_channel_types        # or q2_shorts_vs_long, ... q6_engagement
```
