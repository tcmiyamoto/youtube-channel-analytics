"""Synthetic YouTube API data and a fake API, shared by the unit tests, integration tests and CI.

Nothing here is real data (the repo never commits data files). Payloads copy the shape
of real channels.list and videos.list responses closely enough for the pipeline and dbt
models to treat them as real.

FakeYouTubeAPI stands in for the network, not for our client: it is passed to the real
YouTubeClient as its HTTP session, so retries, quota counting and parsing are all the
production code paths.

Run directly to load sample bronze data for every seed channel (used by CI before dbt build):

    python tests/sample_data.py
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta

# ---- payload builders ------------------------------------------------------


def uploads_playlist_id(channel_id: str) -> str:
    """A channel's uploads playlist is its ID with UC swapped for UU (real API convention)."""
    return "UU" + channel_id[2:]


def make_channel(channel_id: str, title: str, *, video_count: int = 10, subscribers: int = 1_000_000) -> dict:
    return {
        "kind": "youtube#channel",
        "id": channel_id,
        "snippet": {
            "title": title,
            "customUrl": "@" + title.lower().replace(" ", ""),
            "publishedAt": "2012-03-01T00:00:00Z",
            "country": "US",
        },
        "statistics": {  # the API sends counts as strings
            "subscriberCount": str(subscribers),
            "viewCount": str(subscribers * 250),
            "videoCount": str(video_count),
            "hiddenSubscriberCount": False,
        },
        "contentDetails": {"relatedPlaylists": {"uploads": uploads_playlist_id(channel_id)}},
        "status": {"madeForKids": False},
        "topicDetails": {"topicCategories": ["https://en.wikipedia.org/wiki/Entertainment"]},
    }


def make_video(
    video_id: str,
    channel_id: str,
    *,
    title: str = "Sample video",
    duration: str = "PT10M",
    published_at: str = "2024-06-01T15:00:00Z",
    views: int = 100_000,
    likes: int | None = 2_000,
    comments: int | None = 150,
    tags: list[str] | None = None,
    live_broadcast_content: str = "none",
) -> dict:
    statistics = {"viewCount": str(views)}
    if likes is not None:
        statistics["likeCount"] = str(likes)
    if comments is not None:  # absent when comments are turned off
        statistics["commentCount"] = str(comments)
    snippet = {
        "publishedAt": published_at,
        "channelId": channel_id,
        "title": title,
        "description": "Synthetic test video.",
        "categoryId": "24",
        "liveBroadcastContent": live_broadcast_content,
        "defaultAudioLanguage": "en",
        "thumbnails": {"default": {"url": "https://example.invalid/default.jpg"}},
    }
    if tags is not None:
        snippet["tags"] = tags
    return {
        "kind": "youtube#video",
        "id": video_id,
        "snippet": snippet,
        "contentDetails": {"duration": duration, "definition": "hd", "caption": "false", "licensedContent": True},
        "status": {"privacyStatus": "public", "madeForKids": False, "publicStatsViewable": True},
        "statistics": statistics,
        "topicDetails": {"topicCategories": ["https://en.wikipedia.org/wiki/Music"]},
    }


def sample_videos_for_channel(channel_id: str, count: int, *, seed: int = 0) -> list[dict]:
    """A varied, deterministic set of videos: Shorts of both lengths, long-form, and an upcoming stream."""
    rng = random.Random(f"{channel_id}-{seed}")
    durations = ["PT35S", "PT58S", "PT2M30S", "PT8M12S", "PT24M5S", "PT1H2M"]
    titles = ["Top 10 moments!", "Can you guess? 🤔", "NEW SONG (Official Video)", "Day in my life", "How to draw #art"]
    start = date(2015, 1, 1)
    videos = []
    for i in range(count):
        views = rng.randint(1_000, 50_000_000)
        published = start + timedelta(days=rng.randint(0, (date(2026, 11, 1) - start).days))
        videos.append(
            make_video(
                f"{channel_id[2:12]}v{i:05d}",  # 16 chars, unique per channel
                channel_id,
                title=rng.choice(titles),
                duration=rng.choice(durations),
                published_at=f"{published.isoformat()}T{rng.randint(0, 23):02d}:00:00Z",
                views=views,
                likes=views // rng.randint(20, 200),
                comments=views // rng.randint(500, 5000) if i % 7 else None,
                tags=rng.sample(["music", "kids", "funny", "vlog", "challenge", "official"], k=rng.randint(0, 4)),
            )
        )
    # One scheduled stream per channel: zero duration, no stats yet. Must be flagged, not counted.
    videos.append(
        make_video(
            f"{channel_id[2:12]}live0", channel_id, title="Premiere tonight", duration="P0D",
            published_at="2026-11-20T18:00:00Z", views=0, likes=0, comments=0, live_broadcast_content="upcoming",
        )
    )
    return videos


# ---- fake API --------------------------------------------------------------


class FakeResponse:
    def __init__(self, status_code: int, body: dict) -> None:
        self.status_code = status_code
        self._body = body
        self.text = str(body)

    def json(self) -> dict:
        return self._body


def api_error(status_code: int, reason: str) -> FakeResponse:
    """An error response shaped like the real API's."""
    return FakeResponse(
        status_code, {"error": {"code": status_code, "message": f"{reason} (fake)", "errors": [{"reason": reason}]}}
    )


class SimulatedCrash(Exception):
    """Stands in for the process dying (OOM kill, laptop sleep, Ctrl-C) mid-run."""


@dataclass
class FakeYouTubeAPI:
    """In-memory YouTube: channels, uploads playlists, and videos, served like the real endpoints.

    Pass it as `session=` to YouTubeClient. Page tokens are opaque strings, as in the real API.
    Use `queued_errors` to return error responses before normal ones, and `crash_on_call`
    to raise SimulatedCrash on the Nth request.
    """

    channels: dict[str, dict] = field(default_factory=dict)
    playlists: dict[str, list[str]] = field(default_factory=dict)  # playlist ID -> video IDs, newest first
    videos: dict[str, dict] = field(default_factory=dict)
    page_size: int = 50
    queued_errors: list[FakeResponse] = field(default_factory=list)
    crash_on_call: int | None = None
    calls: list[tuple[str, dict]] = field(default_factory=list)

    def add_channel(self, channel: dict, videos: list[dict]) -> None:
        """Register a channel, its uploads playlist, and its Shorts playlist (UUSH...).

        In this fake, videos under a minute are the channel's Shorts. A channel with no
        Shorts gets no Shorts playlist, so asking for it returns 404, as in the real API.
        """
        self.channels[channel["id"]] = channel
        uploads = channel["contentDetails"]["relatedPlaylists"]["uploads"]
        self.playlists[uploads] = [v["id"] for v in videos]
        shorts = [v["id"] for v in videos if v["contentDetails"]["duration"] in ("PT35S", "PT58S")]
        if shorts:
            self.playlists["UUSH" + uploads[2:]] = shorts
        self.videos.update({v["id"]: v for v in videos})

    # requests.Session interface used by YouTubeClient
    def get(self, url: str, params: dict, timeout: float | None = None) -> FakeResponse:
        endpoint = url.rsplit("/", 1)[-1]
        self.calls.append((endpoint, {k: v for k, v in params.items() if k != "key"}))
        if self.crash_on_call is not None and len(self.calls) == self.crash_on_call:
            raise SimulatedCrash(f"simulated crash on call {len(self.calls)}")
        if self.queued_errors:
            return self.queued_errors.pop(0)
        return getattr(self, f"_{endpoint}")(params)

    def _channels(self, params: dict) -> FakeResponse:
        ids = params["id"].split(",")
        return FakeResponse(200, {"items": [self.channels[i] for i in ids if i in self.channels]})

    def _playlistItems(self, params: dict) -> FakeResponse:
        ids = self.playlists.get(params["playlistId"])
        if ids is None:
            return api_error(404, "playlistNotFound")
        start = int(params.get("pageToken", "TOKEN0").removeprefix("TOKEN"))
        page = ids[start : start + self.page_size]
        body = {
            "items": [{"contentDetails": {"videoId": v}} for v in page],
            "pageInfo": {"totalResults": len(ids), "resultsPerPage": self.page_size},
        }
        if start + self.page_size < len(ids):
            body["nextPageToken"] = f"TOKEN{start + self.page_size}"
        return FakeResponse(200, body)

    def _videos(self, params: dict) -> FakeResponse:
        ids = params["id"].split(",")
        # Private or deleted videos are simply missing from the response, as in the real API.
        return FakeResponse(200, {"items": [self.videos[i] for i in ids if i in self.videos]})


# ---- loader for CI ---------------------------------------------------------


def load_sample_bronze(conn, *, data_dir, videos_per_channel: int = 12) -> int:
    """Run the real pipeline against a fake API for every seed channel. Returns videos stored."""
    from youtube_pipeline import backfill, bronze, shorts
    from youtube_pipeline.config import PROJECT_ROOT
    from youtube_pipeline.seeds import read_channels
    from youtube_pipeline.youtube_client import YouTubeClient

    seeds = read_channels(PROJECT_ROOT / "dbt" / "seeds" / "seed_channels.csv")
    api = FakeYouTubeAPI(page_size=5)
    for s in seeds:
        videos = sample_videos_for_channel(s.channel_id, videos_per_channel)
        api.add_channel(make_channel(s.channel_id, s.channel_name, video_count=len(videos)), videos)

    client = YouTubeClient("fake-key", quota_cap=10_000, session=api)
    bronze.ensure_bronze_tables(conn)
    backfill.snapshot_channels(
        conn, client, seeds, backfill_id="ci", data_dir=data_dir, snapshot_date=date.today(), run_id="ci-sample",
    )
    result = backfill.run_backfill(conn, client, backfill_id="ci", data_dir=data_dir, run_id="ci-sample")
    assert result.stop_reason == "complete", result
    shorts_result = shorts.run_shorts_backfill(conn, client, backfill_id="ci", data_dir=data_dir, run_id="ci-sample")
    assert shorts_result.stop_reason == "complete", shorts_result
    return result.videos_inserted


if __name__ == "__main__":
    import tempfile
    from pathlib import Path

    import psycopg2

    from youtube_pipeline.config import load_settings

    settings = load_settings()
    conn = psycopg2.connect(**settings.warehouse_connect_kwargs())
    try:
        with tempfile.TemporaryDirectory() as tmp:
            stored = load_sample_bronze(conn, data_dir=Path(tmp))
    finally:
        conn.close()
    print(f"Loaded sample bronze data into {settings.warehouse_db}: {stored} videos at {datetime.now():%H:%M:%S}")
