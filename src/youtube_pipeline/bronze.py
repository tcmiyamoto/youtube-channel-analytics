"""Load landed files into the bronze schema: bulk, idempotent, all-or-nothing."""

from __future__ import annotations

import logging
from datetime import date
from pathlib import Path

from psycopg2.extensions import connection as PgConnection
from psycopg2.extras import Json, execute_values

from youtube_pipeline import landing
from youtube_pipeline.extract import SOURCE_ARTIST_UPLOADS, SOURCE_MUSIC_CHART

log = logging.getLogger(__name__)

DDL_PATH = Path(__file__).parent / "sql" / "bronze_tables.sql"
PAGE_SIZE = 500  # rows per multi-row INSERT statement


def ensure_bronze_tables(conn: PgConnection) -> None:
    with conn, conn.cursor() as cur:
        cur.execute(DDL_PATH.read_text(encoding="utf-8"))


def _replace(cur, table: str, where: str, where_params: tuple, columns: str, rows: list[tuple]) -> int:
    """Delete this snapshot's existing rows, then bulk insert the new ones."""
    cur.execute(f"delete from {table} where {where}", where_params)
    if cur.rowcount:
        log.info("%s: replaced %d existing rows for this snapshot", table, cur.rowcount)
    execute_values(cur, f"insert into {table} ({columns}) values %s", rows, page_size=PAGE_SIZE)
    return len(rows)


def load_snapshot(conn: PgConnection, *, data_dir: Path, snapshot_date: date) -> dict:
    """Load every completed extract for `snapshot_date` in a single transaction.

    If anything fails, the whole load rolls back and bronze is left exactly as it was.
    """
    ensure_bronze_tables(conn)
    loaded: dict[str, dict] = {}

    with conn, conn.cursor() as cur:  # `with conn` = commit on success, rollback on error
        for source in (SOURCE_ARTIST_UPLOADS, SOURCE_MUSIC_CHART):
            directory = landing.source_dir(data_dir, snapshot_date, source)
            manifest = landing.read_manifest(directory)
            if manifest is None:
                log.warning("No completed %s extract for %s; skipping", source, snapshot_date)
                continue
            run_id = manifest["run_id"]
            counts: dict[str, int] = {}

            if source == SOURCE_ARTIST_UPLOADS:
                counts["raw_channels"] = _replace(
                    cur,
                    "bronze.raw_channels",
                    "snapshot_date = %s",
                    (snapshot_date,),
                    "snapshot_date, channel_id, channel_handle, extracted_at, run_id, payload",
                    [
                        (snapshot_date, r["channel_id"], r["channel_handle"], r["extracted_at"],
                         run_id, Json(r["payload"]))
                        for r in landing.read_jsonl(directory / "channels.jsonl")
                    ],
                )
            else:
                counts["raw_chart_entries"] = _replace(
                    cur,
                    "bronze.raw_chart_entries",
                    "snapshot_date = %s",
                    (snapshot_date,),
                    "snapshot_date, region_code, rank, video_id, extracted_at, run_id",
                    [
                        (snapshot_date, r["region_code"], r["rank"], r["video_id"],
                         r["extracted_at"], run_id)
                        for r in landing.read_jsonl(directory / "chart_entries.jsonl")
                    ],
                )

            # Videos from both sources share one table, so only this source's rows are replaced.
            counts["raw_videos"] = _replace(
                cur,
                "bronze.raw_videos",
                "snapshot_date = %s and source = %s",
                (snapshot_date, source),
                "snapshot_date, video_id, source, seed_channel_id, extracted_at, run_id, payload",
                [
                    (snapshot_date, r["video_id"], source, r.get("seed_channel_id"),
                     r["extracted_at"], run_id, Json(r["payload"]))
                    for r in landing.read_jsonl(directory / "videos.jsonl")
                ],
            )

            cur.execute(
                """
                insert into bronze.extract_runs
                    (run_id, snapshot_date, source, started_at, finished_at,
                     quota_units, channels, videos, chart_entries, missing_handles)
                values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    run_id, snapshot_date, source, manifest["started_at"], manifest["finished_at"],
                    manifest["quota_units"], manifest["channels"], manifest["videos"],
                    manifest["chart_entries"], Json(manifest["missing_handles"]),
                ),
            )
            loaded[source] = counts
            log.info("Loaded %s for %s: %s", source, snapshot_date, counts)

    return loaded
