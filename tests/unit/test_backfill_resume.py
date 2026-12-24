"""run_backfill: budgets, stops, and resuming, with a fake API and an in-memory checkpoint store.

The real checkpoint store is Postgres. Here it is replaced by InMemoryBronze, which keeps the
same contract as bronze.py (a page and its checkpoint are saved together; inserts ignore
duplicates), so these tests run in milliseconds and focus on the loop's logic. The
integration tests prove the Postgres side keeps that contract.
"""

import pytest
from sample_data import FakeYouTubeAPI, SimulatedCrash, api_error, make_channel, sample_videos_for_channel

from youtube_pipeline import backfill
from youtube_pipeline.bronze import ChannelProgress
from youtube_pipeline.youtube_client import YouTubeClient

CHANNELS = ["UC" + c * 22 for c in "abc"]
VIDEOS_PER_CHANNEL = [23, 7, 12]  # with 5 per page: 5 + 2 + 3 = 10 pages


class InMemoryBronze:
    """Stand-in for youtube_pipeline.bronze with the same save-page contract."""

    def __init__(self, channel_ids):
        self.progress = {
            cid: {"rank": rank, "token": None, "pages": 0, "status": "pending"}
            for rank, cid in enumerate(channel_ids, start=1)
        }
        self.videos = {}  # video_id -> seed channel
        self.saved_pages = []

    def unfinished_channels(self, conn, *, backfill_id):
        return [
            ChannelProgress(cid, p["rank"], "UU" + cid[2:], p["token"], p["pages"])
            for cid, p in sorted(self.progress.items(), key=lambda kv: kv[1]["rank"])
            if p["status"] != "done"
        ]

    def save_page(self, conn, *, backfill_id, channel_id, run_id, videos, videos_listed, next_page_token,
                  playlist_total):
        new = [v for v in videos if v["video_id"] not in self.videos]
        self.videos.update({v["video_id"]: channel_id for v in new})
        p = self.progress[channel_id]
        p["token"], p["pages"] = next_page_token, p["pages"] + 1
        p["status"] = "done" if next_page_token is None else "in_progress"
        self.saved_pages.append((channel_id, p["pages"]))
        return len(new)


@pytest.fixture
def api():
    api = FakeYouTubeAPI(page_size=5)
    for cid, n in zip(CHANNELS, VIDEOS_PER_CHANNEL, strict=True):
        # sample_videos_for_channel adds one upcoming stream, so n - 1 regular videos
        api.add_channel(make_channel(cid, cid[:6]), sample_videos_for_channel(cid, n - 1))
    return api


@pytest.fixture
def store(monkeypatch):
    store = InMemoryBronze(CHANNELS)
    monkeypatch.setattr(backfill, "bronze", store)
    return store


def run(api, tmp_path, *, budget=1000, **kwargs):
    client = YouTubeClient("fake-key", budget, session=api, sleep=lambda s: None)
    return backfill.run_backfill(None, client, backfill_id="test", data_dir=tmp_path, run_id="r", **kwargs), client


def all_video_ids(api):
    return set(api.videos)


def test_complete_run_stores_every_video_once(api, store, tmp_path):
    result, client = run(api, tmp_path)
    assert result.stop_reason == "complete"
    assert result.pages == 10
    assert client.units_used == 20  # 2 units per page
    assert set(store.videos) == all_video_ids(api)
    assert result.videos_inserted == sum(VIDEOS_PER_CHANNEL)


def test_each_page_is_landed_as_a_file(api, store, tmp_path):
    run(api, tmp_path)
    files = sorted(tmp_path.glob("landing/backfill/backfill_id=test/channel_id=*/page_*.jsonl"))
    assert len(files) == 10
    assert files[0].name == "page_00001.jsonl"


def test_budget_stop_then_resume_finishes_with_no_gaps_or_duplicates(api, store, tmp_path):
    first, _ = run(api, tmp_path, budget=7)  # room for 3 pages (6 units), not a 4th
    assert first.stop_reason == "budget"
    assert first.pages == 3

    second, _ = run(api, tmp_path, budget=1000)
    assert second.stop_reason == "complete"
    assert first.pages + second.pages == 10
    assert set(store.videos) == all_video_ids(api)
    assert first.videos_inserted + second.videos_inserted == sum(VIDEOS_PER_CHANNEL)


def test_resume_continues_from_the_saved_page_token(api, store, tmp_path):
    run(api, tmp_path, max_pages=2)
    api.calls.clear()
    run(api, tmp_path, max_pages=1)
    playlist_call = next(params for endpoint, params in api.calls if endpoint == "playlistItems")
    assert playlist_call["pageToken"] == "TOKEN10"  # page 3 of the first channel


def test_max_pages_stops_early(api, store, tmp_path):
    result, _ = run(api, tmp_path, max_pages=4)
    assert (result.stop_reason, result.pages) == ("max_pages", 4)


def test_youtube_daily_quota_stops_cleanly_and_keeps_finished_pages(api, store, tmp_path):
    run(api, tmp_path, max_pages=2)
    api.queued_errors = [api_error(403, "quotaExceeded")]
    result, _ = run(api, tmp_path)
    assert result.stop_reason == "youtube_daily_quota"
    assert len(store.saved_pages) == 2  # nothing lost, nothing half-saved


def test_crash_mid_page_redoes_that_page_on_the_next_run(api, store, tmp_path):
    # Calls alternate playlistItems, videos. Call 6 is page 3's videos.list: page 3 was
    # fetched but never saved when the "process died".
    api.crash_on_call = 6
    with pytest.raises(SimulatedCrash):
        run(api, tmp_path)
    assert len(store.saved_pages) == 2

    api.crash_on_call = None
    result, _ = run(api, tmp_path)
    assert result.stop_reason == "complete"
    assert store.saved_pages[2] == (CHANNELS[0], 3)  # page 3 redone, not skipped
    assert set(store.videos) == all_video_ids(api)


def test_videos_missing_from_the_api_are_skipped_not_fatal(api, store, tmp_path):
    # A video deleted between the playlist call and the videos call is just absent.
    deleted = next(iter(api.videos))
    del api.videos[deleted]
    result, _ = run(api, tmp_path)
    assert result.stop_reason == "complete"
    assert deleted not in store.videos
