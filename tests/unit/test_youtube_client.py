"""YouTubeClient: quota counting, the per-run cap, retry rules, and response parsing."""

import pytest
import requests
from sample_data import FakeResponse, FakeYouTubeAPI, api_error, make_channel, make_video

from youtube_pipeline.youtube_client import (
    PlaylistNotFoundError,
    QuotaCapReachedError,
    QuotaExceededError,
    YouTubeAPIError,
    YouTubeClient,
    chunked,
)

CHANNEL_ID = "UC" + "a" * 22


def make_client(api, *, quota_cap=100, max_retries=3):
    sleeps = []
    client = YouTubeClient(
        "secret-key-123", quota_cap, session=api, max_retries=max_retries, backoff_seconds=1, sleep=sleeps.append
    )
    return client, sleeps


def api_with_videos(n):
    api = FakeYouTubeAPI()
    api.add_channel(make_channel(CHANNEL_ID, "Test"), [make_video(f"vid{i:03d}", CHANNEL_ID) for i in range(n)])
    return api


def test_chunked_splits_into_batches_of_at_most_size():
    assert list(chunked(range(7), 3)) == [[0, 1, 2], [3, 4, 5], [6]]
    assert list(chunked([], 50)) == []


def test_empty_api_key_is_rejected():
    with pytest.raises(ValueError):
        YouTubeClient("", 100)


def test_each_call_costs_one_unit():
    client, _ = make_client(api_with_videos(3))
    client.get_channels([CHANNEL_ID])
    client.get_playlist_page("UU" + CHANNEL_ID[2:])
    assert client.units_used == 2
    assert client.units_remaining == 98


def test_get_videos_batches_ids_in_fifties():
    api = api_with_videos(120)
    client, _ = make_client(api)
    videos = client.get_videos(f"vid{i:03d}" for i in range(120))
    assert len(videos) == 120
    assert [len(params["id"].split(",")) for _, params in api.calls] == [50, 50, 20]


def test_playlist_page_returns_ids_token_and_total():
    api = api_with_videos(120)
    client, _ = make_client(api)
    first = client.get_playlist_page("UU" + CHANNEL_ID[2:])
    assert len(first.video_ids) == 50
    assert first.total_results == 120
    last = client.get_playlist_page("UU" + CHANNEL_ID[2:], "TOKEN100")
    assert len(last.video_ids) == 20
    assert last.next_page_token is None  # the last page has no token


def test_server_errors_are_retried_with_exponential_backoff():
    api = api_with_videos(1)
    api.queued_errors = [api_error(500, "backendError"), api_error(503, "backendError")]
    client, sleeps = make_client(api)
    assert client.get_channels([CHANNEL_ID])[0]["id"] == CHANNEL_ID
    assert sleeps == [1, 2]  # 1s, then 2s
    assert client.units_used == 3  # YouTube charges failed calls too


def test_rate_limits_are_retried():
    api = api_with_videos(1)
    api.queued_errors = [api_error(403, "rateLimitExceeded"), api_error(429, "tooManyRequests")]
    client, sleeps = make_client(api)
    client.get_channels([CHANNEL_ID])
    assert len(sleeps) == 2


def test_daily_quota_exhausted_fails_fast_without_retrying():
    api = api_with_videos(1)
    api.queued_errors = [api_error(403, "quotaExceeded")]
    client, sleeps = make_client(api)
    with pytest.raises(QuotaExceededError):
        client.get_channels([CHANNEL_ID])
    assert sleeps == []
    assert len(api.calls) == 1


def test_client_errors_are_not_retried():
    api = api_with_videos(1)
    api.queued_errors = [api_error(400, "badRequest")]
    client, sleeps = make_client(api)
    with pytest.raises(YouTubeAPIError, match="badRequest"):
        client.get_channels([CHANNEL_ID])
    assert sleeps == []


def test_gives_up_after_max_retries():
    api = api_with_videos(1)
    api.queued_errors = [api_error(500, "backendError")] * 10
    client, _ = make_client(api, max_retries=3)
    with pytest.raises(YouTubeAPIError, match="after 4 attempts"):
        client.get_channels([CHANNEL_ID])
    assert len(api.calls) == 4


def test_quota_cap_stops_before_making_the_call():
    api = api_with_videos(1)
    client, _ = make_client(api, quota_cap=2)
    client.get_channels([CHANNEL_ID])
    client.get_channels([CHANNEL_ID])
    with pytest.raises(QuotaCapReachedError):
        client.get_channels([CHANNEL_ID])
    assert len(api.calls) == 2  # the third request was never sent


def test_api_key_never_appears_in_error_messages():
    class LeakyNetwork:
        """A network error whose message includes the full URL, key and all, as requests' do."""

        def get(self, url, params, timeout=None):
            raise requests.ConnectionError(f"failed to reach {url}?key={params['key']}")

    client = YouTubeClient("secret-key-123", 100, session=LeakyNetwork(), max_retries=1, sleep=lambda s: None)
    with pytest.raises(YouTubeAPIError) as exc_info:
        client.get_channels([CHANNEL_ID])
    assert "secret-key-123" not in str(exc_info.value)


def test_non_json_error_body_is_handled():
    class HtmlErrorPage(FakeResponse):
        """Load balancers sometimes answer with an HTML page instead of JSON."""

        def json(self):
            raise ValueError("not JSON")

    api = api_with_videos(1)
    api.queued_errors = [HtmlErrorPage(502, {})]
    client, sleeps = make_client(api)
    client.get_channels([CHANNEL_ID])
    assert sleeps == [1]


def test_missing_playlist_raises_its_own_error():
    """A channel with no Shorts has no Shorts playlist: callers need to tell that apart."""
    client, sleeps = make_client(api_with_videos(1))
    with pytest.raises(PlaylistNotFoundError):
        client.get_playlist_page("UUSH" + "z" * 22)
    assert sleeps == []
