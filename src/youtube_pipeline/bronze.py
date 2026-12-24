"""Bronze-layer database operations: bulk, idempotent loads and backfill checkpoints."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from psycopg2.extensions import connection as PgConnection
from psycopg2.extras import Json, execute_values

from youtube_pipeline.seeds import SeedChannel

log = logging.getLogger(__name__)

DDL_PATH = Path(__file__).parent / "sql" / "bronze_tables.sql"
PAGE_SIZE = 500  # rows per multi-row INSERT statement


@dataclass(frozen=True)
class ChannelProgress:
    channel_id: str
    seed_rank: int
    uploads_playlist_id: str
    next_page_token: str | None
    pages_done: int


def ensure_bronze_tables(conn: PgConnection) -> None:
    with conn, conn.cursor() as cur:
        cur.execute(DDL_PATH.read_text(encoding="utf-8"))


def load_channel_snapshot(
    conn: PgConnection, *, snapshot_date: date, run_id: str, records: list[dict]
) -> int:
    """Replace this date's channel snapshot (delete-then-insert, one transaction)."""
    with conn, conn.cursor() as cur:
        cur.execute("delete from bronze.raw_channels where snapshot_date = %s", (snapshot_date,))
        execute_values(
            cur,
            "insert into bronze.raw_channels (snapshot_date, channel_id, extracted_at, run_id, payload) values %s",
            [(snapshot_date, r["channel_id"], r["extracted_at"], run_id, Json(r["payload"])) for r in records],
        )
    return len(records)


def register_channels(
    conn: PgConnection, *, backfill_id: str, seeds: list[SeedChannel], channels: list[dict]
) -> None:
    """Add a progress row for any seed channel this backfill hasn't seen yet.

    Existing rows are left alone (ON CONFLICT DO NOTHING): they hold resume positions.
    """
    rank = {s.channel_id: s.rank for s in seeds}
    rows = [
        (backfill_id, c["id"], rank[c["id"]], c["contentDetails"]["relatedPlaylists"]["uploads"])
        for c in channels
    ]
    with conn, conn.cursor() as cur:
        execute_values(
            cur,
            """
            insert into bronze.backfill_progress (backfill_id, channel_id, seed_rank, uploads_playlist_id)
            values %s
            on conflict (backfill_id, channel_id) do nothing
            """,
            rows,
        )


def unfinished_channels(conn: PgConnection, *, backfill_id: str) -> list[ChannelProgress]:
    with conn, conn.cursor() as cur:
        cur.execute(
            """
            select channel_id, seed_rank, uploads_playlist_id, next_page_token, pages_done
            from bronze.backfill_progress
            where backfill_id = %s and status <> 'done'
            order by seed_rank
            """,
            (backfill_id,),
        )
        return [ChannelProgress(*row) for row in cur.fetchall()]


def save_page(
    conn: PgConnection,
    *,
    backfill_id: str,
    channel_id: str,
    run_id: str,
    videos: list[dict],
    videos_listed: int,
    next_page_token: str | None,
    playlist_total: int | None,
) -> int:
    """Insert one page of videos AND advance the channel's checkpoint, atomically.

    Both happen in one transaction, so a crash leaves either both or neither. If the
    process dies before commit, the next run redoes this page; ON CONFLICT DO NOTHING
    makes that redo harmless. No page can be skipped, and none can be counted twice.
    Returns how many videos were new.
    """
    with conn, conn.cursor() as cur:
        inserted = []
        if videos:
            inserted = execute_values(
                cur,
                """
                insert into bronze.raw_videos
                    (backfill_id, video_id, seed_channel_id, extracted_at, run_id, payload)
                values %s
                on conflict (backfill_id, video_id) do nothing
                returning video_id
                """,
                [
                    (backfill_id, v["video_id"], channel_id, v["extracted_at"], run_id, Json(v["payload"]))
                    for v in videos
                ],
                page_size=PAGE_SIZE,
                fetch=True,
            )
        cur.execute(
            """
            update bronze.backfill_progress
            set next_page_token = %(token)s,
                status          = case when %(token)s is null then 'done' else 'in_progress' end,
                pages_done      = pages_done + 1,
                videos_listed   = videos_listed + %(listed)s,
                videos_fetched  = videos_fetched + %(fetched)s,
                videos_inserted = videos_inserted + %(inserted)s,
                playlist_total  = coalesce(%(total)s, playlist_total),
                started_at      = coalesce(started_at, now()),
                finished_at     = case when %(token)s is null then now() end,
                updated_at      = now()
            where backfill_id = %(backfill_id)s and channel_id = %(channel_id)s
            """,
            {
                "token": next_page_token,
                "listed": videos_listed,
                "fetched": len(videos),
                "inserted": len(inserted),
                "total": playlist_total,
                "backfill_id": backfill_id,
                "channel_id": channel_id,
            },
        )
    return len(inserted)


def record_run(conn: PgConnection, **run: object) -> None:
    with conn, conn.cursor() as cur:
        cur.execute(
            """
            insert into bronze.backfill_runs
                (run_id, backfill_id, started_at, finished_at, quota_cap, quota_units,
                 pages, videos_inserted, stop_reason)
            values (%(run_id)s, %(backfill_id)s, %(started_at)s, %(finished_at)s, %(quota_cap)s,
                    %(quota_units)s, %(pages)s, %(videos_inserted)s, %(stop_reason)s)
            """,
            run,
        )


def progress_report(conn: PgConnection, *, backfill_id: str) -> list[dict]:
    """Per-channel progress, with coverage against the channel's own videoCount.

    Coverage below 100% once a channel is done is expected for channels with more
    than ~20k uploads (the API's playlist limit) and for private/deleted videos.
    """
    with conn, conn.cursor() as cur:
        cur.execute(
            """
            with latest_channel as (
                select distinct on (channel_id)
                    channel_id,
                    payload -> 'snippet' ->> 'title' as title,
                    (payload -> 'statistics' ->> 'videoCount')::int as reported_videos
                from bronze.raw_channels
                order by channel_id, snapshot_date desc
            ),
            stored as (
                select seed_channel_id as channel_id, count(*) as videos_stored
                from bronze.raw_videos
                where backfill_id = %(backfill_id)s
                group by 1
            )
            select p.seed_rank, c.title, p.status, p.pages_done, p.videos_listed,
                   p.videos_fetched, coalesce(s.videos_stored, 0) as videos_stored,
                   p.playlist_total, c.reported_videos,
                   round(coalesce(s.videos_stored, 0)::numeric / nullif(c.reported_videos, 0), 3) as coverage
            from bronze.backfill_progress p
            left join latest_channel c using (channel_id)
            left join stored s using (channel_id)
            where p.backfill_id = %(backfill_id)s
            order by p.seed_rank
            """,
            {"backfill_id": backfill_id},
        )
        columns = [d.name for d in cur.description]
        return [dict(zip(columns, row, strict=True)) for row in cur.fetchall()]
