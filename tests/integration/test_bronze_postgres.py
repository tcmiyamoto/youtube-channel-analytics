"""The backfill against a real Postgres: atomic checkpoints, idempotent loads, crash and resume.

These are the guarantees the whole backfill rests on, proven where they actually live
(Postgres transactions and unique constraints), with a fake API instead of the network.
"""

from datetime import UTC, date, datetime

import psycopg2
import pytest
from sample_data import FakeYouTubeAPI, SimulatedCrash, make_channel, make_video, sample_videos_for_channel

from youtube_pipeline import backfill, bronze, incremental, shorts
from youtube_pipeline.seeds import SeedChannel
from youtube_pipeline.youtube_client import YouTubeClient

SEEDS = [
    SeedChannel(rank, "UC" + letter * 22, f"Channel {letter.upper()}", "creator", "en", "US")
    for rank, letter in enumerate("abc", start=1)
]
VIDEOS_PER_CHANNEL = [23, 7, 12]  # including one upcoming stream each; 10 pages at 5 per page


def query(conn, sql, params=None):
    with conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall()


def scalar(conn, sql, params=None):
    return query(conn, sql, params)[0][0]


@pytest.fixture
def api():
    api = FakeYouTubeAPI(page_size=5)
    for seed, n in zip(SEEDS, VIDEOS_PER_CHANNEL, strict=True):
        api.add_channel(make_channel(seed.channel_id, seed.channel_name, video_count=n),
                        sample_videos_for_channel(seed.channel_id, n - 1))
    return api


def run_once(conn, api, tmp_path, *, budget=1000, run_id="run", **kwargs):
    """One pipeline run, as the CLI does it: snapshot channels, then resume the backfill."""
    client = YouTubeClient("fake-key", budget, session=api, sleep=lambda s: None)
    backfill.snapshot_channels(conn, client, SEEDS, backfill_id="t", data_dir=tmp_path,
                               snapshot_date=date(2026, 12, 23), run_id=run_id)
    return backfill.run_backfill(conn, client, backfill_id="t", data_dir=tmp_path, run_id=run_id, **kwargs)


def assert_backfill_is_complete_and_exact(conn, api, tmp_path):
    stored = query(conn, "select video_id from bronze.raw_videos where backfill_id = 't'")
    stored_ids = [row[0] for row in stored]
    assert len(stored_ids) == len(set(stored_ids)), "a video was stored twice"
    assert set(stored_ids) == set(api.videos), "a video was skipped"
    assert scalar(conn, "select count(*) from bronze.backfill_progress where status <> 'done'") == 0
    # Checkpoint counters agree with the rows actually stored (the bronze Soda check, in miniature).
    assert scalar(conn, "select sum(videos_inserted) from bronze.backfill_progress") == len(stored_ids)
    # One landing file per page saved.
    pages = scalar(conn, "select sum(pages_done) from bronze.backfill_progress")
    assert len(list(tmp_path.glob("landing/backfill/**/page_*.jsonl"))) == pages


def test_full_backfill(conn, api, tmp_path):
    result = run_once(conn, api, tmp_path)
    assert (result.stop_reason, result.pages) == ("complete", 10)
    assert_backfill_is_complete_and_exact(conn, api, tmp_path)


def test_budget_stops_resume_across_several_runs(conn, api, tmp_path):
    # 7 units: 1 for the channel snapshot, then 3 pages at 2 units each.
    for day in range(1, 5):
        result = run_once(conn, api, tmp_path, budget=7, run_id=f"day{day}")
        if result.stop_reason == "complete":
            break
        assert result.stop_reason == "budget"
    assert day == 4  # 10 pages at 3 per run
    assert_backfill_is_complete_and_exact(conn, api, tmp_path)


def test_crash_then_rerun_loses_and_duplicates_nothing(conn, api, tmp_path):
    # Call 1 is channels.list; then page n is calls 2n (playlistItems) and 2n+1 (videos).
    # Call 9 is page 4's videos.list: page 4 was listed but not saved when the process "dies".
    api.crash_on_call = 9
    with pytest.raises(SimulatedCrash):
        run_once(conn, api, tmp_path)
    conn.rollback()
    assert scalar(conn, "select sum(pages_done) from bronze.backfill_progress") == 3

    api.crash_on_call = None
    assert run_once(conn, api, tmp_path).stop_reason == "complete"
    assert_backfill_is_complete_and_exact(conn, api, tmp_path)


def test_redoing_a_page_inserts_nothing_new(conn, api, tmp_path):
    run_once(conn, api, tmp_path)
    before = scalar(conn, "select count(*) from bronze.raw_videos")
    page = [{"video_id": vid, "extracted_at": "2026-12-23T00:00:00Z", "payload": api.videos[vid]}
            for vid in list(api.videos)[:5]]
    inserted = bronze.save_page(conn, backfill_id="t", channel_id=SEEDS[0].channel_id, run_id="redo",
                                videos=page, videos_listed=5, next_page_token=None, playlist_total=None)
    assert inserted == 0
    assert scalar(conn, "select count(*) from bronze.raw_videos") == before


def test_page_and_checkpoint_commit_together_or_not_at_all(conn, api, tmp_path):
    """If saving the checkpoint fails, the page's videos must not be committed either."""
    bronze.register_channels(conn, backfill_id="t", seeds=SEEDS, channels=list(api.channels.values()))
    # Make the checkpoint update fail, as if the process died between the two statements.
    with conn, conn.cursor() as cur:
        cur.execute("""
            create function bronze.fail() returns trigger language plpgsql as
            $$ begin raise exception 'simulated failure saving checkpoint'; end $$;
            create trigger fail_checkpoint before update on bronze.backfill_progress
            for each row execute function bronze.fail();
        """)
    page = [{"video_id": vid, "extracted_at": "2026-12-23T00:00:00Z", "payload": api.videos[vid]}
            for vid in list(api.videos)[:5]]

    with pytest.raises(psycopg2.errors.RaiseException):
        bronze.save_page(conn, backfill_id="t", channel_id=SEEDS[0].channel_id, run_id="r",
                         videos=page, videos_listed=5, next_page_token="TOKEN5", playlist_total=23)

    assert scalar(conn, "select count(*) from bronze.raw_videos") == 0


def test_rerunning_registration_keeps_resume_positions(conn, api, tmp_path):
    run_once(conn, api, tmp_path, max_pages=2)
    token_before = scalar(conn, "select next_page_token from bronze.backfill_progress where seed_rank = 1")
    bronze.register_channels(conn, backfill_id="t", seeds=SEEDS, channels=list(api.channels.values()))
    assert scalar(conn, "select next_page_token from bronze.backfill_progress where seed_rank = 1") == token_before
    assert token_before == "TOKEN10"


def test_channel_snapshot_rerun_replaces_that_day(conn, api, tmp_path):
    run_once(conn, api, tmp_path, max_pages=0)
    run_once(conn, api, tmp_path, max_pages=0)
    assert scalar(conn, "select count(*) from bronze.raw_channels") == len(SEEDS)


# ---- Shorts labels ---------------------------------------------------------


def run_shorts(conn, api, tmp_path, *, budget=1000, run_id="shorts"):
    client = YouTubeClient("fake-key", budget, session=api, sleep=lambda s: None)
    return shorts.run_shorts_backfill(conn, client, backfill_id="t", data_dir=tmp_path, run_id=run_id)


def fake_shorts(api):
    return {vid for pl, ids in api.playlists.items() if pl.startswith("UUSH") for vid in ids}


def test_shorts_labels_match_the_shorts_playlists(conn, api, tmp_path):
    run_once(conn, api, tmp_path)
    assert run_shorts(conn, api, tmp_path).stop_reason == "complete"
    stored = {row[0] for row in query(conn, "select video_id from bronze.raw_shorts_playlist_items")}
    assert stored == fake_shorts(api)
    assert scalar(conn, "select count(*) from bronze.shorts_progress where status <> 'done'") == 0


def test_channel_without_shorts_playlist_is_marked_done(conn, api, tmp_path):
    del api.playlists["UUSH" + SEEDS[1].channel_id[2:]]
    run_once(conn, api, tmp_path)
    assert run_shorts(conn, api, tmp_path).stop_reason == "complete"
    total, status = query(conn, "select playlist_total, status from bronze.shorts_progress where seed_rank = 2")[0]
    assert (total, status) == (0, "done")


def test_shorts_pull_resumes_after_budget_stop(conn, api, tmp_path):
    run_once(conn, api, tmp_path)
    runs = 0
    while run_shorts(conn, api, tmp_path, budget=1, run_id=f"s{runs}").stop_reason != "complete":
        runs += 1
        assert runs < 20
    stored = [row[0] for row in query(conn, "select video_id from bronze.raw_shorts_playlist_items")]
    assert len(stored) == len(set(stored))
    assert set(stored) == fake_shorts(api)


# ---- daily incremental -----------------------------------------------------


def upload_new_video(api, seed, video_id, *, short):
    """Simulate a channel uploading after the backfill: newest first in its playlists."""
    now = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    video = make_video(video_id, seed.channel_id, duration="PT40S" if short else "PT12M", published_at=now)
    api.videos[video_id] = video
    api.playlists["UU" + seed.channel_id[2:]].insert(0, video_id)
    if short:
        api.playlists.setdefault("UUSH" + seed.channel_id[2:], []).insert(0, video_id)


def run_daily(conn, api, tmp_path, *, budget=1000, run_id="daily"):
    client = YouTubeClient("fake-key", budget, session=api, sleep=lambda s: None)
    return incremental.run_incremental(conn, client, backfill_id="t", data_dir=tmp_path, run_id=run_id,
                                       run_date=date(2026, 12, 24)), client


@pytest.fixture
def backfilled(conn, api, tmp_path):
    run_once(conn, api, tmp_path)
    run_shorts(conn, api, tmp_path)
    return conn


def test_incremental_adds_only_new_videos_and_their_shorts_labels(backfilled, api, tmp_path):
    conn = backfilled
    before = scalar(conn, "select count(*) from bronze.raw_videos")
    upload_new_video(api, SEEDS[0], "newShort0001", short=True)
    upload_new_video(api, SEEDS[0], "newLong00001", short=False)
    upload_new_video(api, SEEDS[2], "newLong00002", short=False)

    result, client = run_daily(conn, api, tmp_path)

    assert result.stop_reason == "complete"
    assert (result.new_videos, result.new_shorts) == (3, 1)
    assert scalar(conn, "select count(*) from bronze.raw_videos") == before + 3
    assert scalar(conn, "select count(*) from bronze.raw_shorts_playlist_items where video_id = 'newShort0001'") == 1
    # One playlist page per channel and list is enough: each first page reaches known videos.
    assert result.pages == 2 * len(SEEDS)
    # Checkpoint counters still match the rows stored (the bronze Soda check).
    assert scalar(conn, "select sum(videos_inserted) from bronze.backfill_progress") == before + 3
    # Only the three new videos are recent enough for a stats reading.
    assert result.stats_read == 3


def test_incremental_rerun_same_day_changes_nothing(backfilled, api, tmp_path):
    conn = backfilled
    upload_new_video(api, SEEDS[1], "newLong00003", short=False)
    run_daily(conn, api, tmp_path)
    videos = scalar(conn, "select count(*) from bronze.raw_videos")
    second, _ = run_daily(conn, api, tmp_path, run_id="daily-rerun")
    assert (second.new_videos, second.new_shorts) == (0, 0)
    assert scalar(conn, "select count(*) from bronze.raw_videos") == videos
    assert scalar(conn, "select count(*) from bronze.raw_video_stats") == 1  # same day: replaced, not added


def test_incremental_out_of_budget_stops_cleanly_and_catches_up_next_day(backfilled, api, tmp_path):
    conn = backfilled
    upload_new_video(api, SEEDS[0], "newShort0002", short=True)
    first, _ = run_daily(conn, api, tmp_path, budget=4)
    assert first.stop_reason == "budget"
    second, _ = run_daily(conn, api, tmp_path, run_id="next-day")
    assert second.stop_reason == "complete"
    assert scalar(conn, "select count(*) from bronze.raw_videos where video_id = 'newShort0002'") == 1
    assert scalar(conn, "select count(*) from bronze.raw_shorts_playlist_items where video_id = 'newShort0002'") == 1
