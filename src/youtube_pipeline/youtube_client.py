"""Thin YouTube Data API v3 client with quota tracking, a quota cap, and retries.

Every endpoint used here costs 1 quota unit per call. search.list (100 units) is
deliberately not implemented.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass

import requests

log = logging.getLogger(__name__)

API_BASE = "https://www.googleapis.com/youtube/v3"
MAX_IDS_PER_CALL = 50  # videos.list and playlistItems.list both cap at 50

# 403 reasons that mean "slow down", which are worth retrying.
RATE_LIMIT_REASONS = {"rateLimitExceeded", "userRateLimitExceeded"}
# 403 reasons that mean the daily quota is gone. It resets at midnight Pacific,
# so retrying within the run only wastes time: fail fast with a clear message.
DAILY_QUOTA_REASONS = {"quotaExceeded", "dailyLimitExceeded"}


# A call costs 1 unit whatever parts it asks for, so ask for everything useful.
CHANNEL_PARTS = "snippet,statistics,contentDetails,topicDetails,brandingSettings,status"
VIDEO_PARTS = "snippet,contentDetails,statistics,topicDetails,status,liveStreamingDetails"


@dataclass(frozen=True)
class PlaylistPage:
    video_ids: list[str]
    next_page_token: str | None  # None on the last page
    total_results: int | None


class YouTubeAPIError(Exception):
    """A request failed in a way retrying won't fix, or retries ran out."""


class QuotaExceededError(YouTubeAPIError):
    """YouTube says the project's daily quota is used up."""


class QuotaCapReachedError(YouTubeAPIError):
    """Our own per-run safety cap was reached before YouTube's limit."""


class PlaylistNotFoundError(YouTubeAPIError):
    """The playlist doesn't exist (e.g. a channel with no Shorts has no Shorts playlist)."""


def chunked(items: Iterable[str], size: int) -> Iterator[list[str]]:
    """Yield lists of at most `size` items."""
    batch: list[str] = []
    for item in items:
        batch.append(item)
        if len(batch) == size:
            yield batch
            batch = []
    if batch:
        yield batch


class YouTubeClient:
    def __init__(
        self,
        api_key: str,
        quota_cap: int,
        *,
        session: requests.Session | None = None,
        max_retries: int = 4,
        backoff_seconds: float = 1.0,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if not api_key:
            raise ValueError("YouTube API key is empty. Set YOUTUBE_API_KEY in .env.")
        self._api_key = api_key
        self.quota_cap = quota_cap
        self.units_used = 0
        self._session = session or requests.Session()
        self._max_retries = max_retries
        self._backoff_seconds = backoff_seconds
        self._sleep = sleep

    # ---- low level -------------------------------------------------------

    def _charge_one_unit(self, endpoint: str) -> None:
        if self.units_used + 1 > self.quota_cap:
            raise QuotaCapReachedError(
                f"Per-run quota cap of {self.quota_cap} units reached before calling {endpoint}."
            )
        self.units_used += 1  # YouTube charges for failed calls too.

    @property
    def units_remaining(self) -> int:
        return self.quota_cap - self.units_used

    def get(self, endpoint: str, params: dict) -> dict:
        """GET an endpoint, retrying 5xx, 429 and rate limits with exponential backoff.

        Error messages never include the request URL, because it contains the API key.
        """
        for attempt in range(self._max_retries + 1):
            self._charge_one_unit(endpoint)
            problem: str
            try:
                response = self._session.get(
                    f"{API_BASE}/{endpoint}",
                    params={**params, "key": self._api_key},
                    timeout=30,
                )
            except requests.RequestException as exc:
                # str(exc) can contain the URL (and key), so log only the type.
                problem = f"network error ({type(exc).__name__})"
            else:
                if response.status_code == 200:
                    return response.json()
                reason, message = _error_reason(response)
                problem = f"HTTP {response.status_code} ({reason}) {message}".strip()
                if reason in DAILY_QUOTA_REASONS:
                    raise QuotaExceededError(
                        f"{endpoint}: daily quota exhausted ({reason}). It resets at midnight Pacific."
                    )
                retryable = (
                    response.status_code >= 500
                    or response.status_code == 429
                    or reason in RATE_LIMIT_REASONS
                )
                if reason == "playlistNotFound":
                    raise PlaylistNotFoundError(f"{endpoint}: {problem}")
                if not retryable:
                    raise YouTubeAPIError(f"{endpoint} failed: {problem}")

            if attempt == self._max_retries:
                break
            wait = self._backoff_seconds * 2**attempt
            log.warning(
                "%s: %s; retry %d/%d in %.0fs",
                endpoint, problem, attempt + 1, self._max_retries, wait,
            )
            self._sleep(wait)

        raise YouTubeAPIError(
            f"{endpoint} failed after {self._max_retries + 1} attempts: {problem}"
        )

    # ---- endpoints -------------------------------------------------------

    def get_channels(self, channel_ids: Iterable[str]) -> list[dict]:
        """channels.list by ID, 50 per call (1 unit for all 50 seed channels)."""
        channels: list[dict] = []
        for batch in chunked(channel_ids, MAX_IDS_PER_CALL):
            data = self.get(
                "channels",
                {"part": CHANNEL_PARTS, "id": ",".join(batch), "maxResults": MAX_IDS_PER_CALL},
            )
            channels.extend(data.get("items", []))
        return channels

    def get_playlist_page(self, playlist_id: str, page_token: str | None = None) -> PlaylistPage:
        """One page (up to 50 items) of playlistItems.list.

        Returning a single page, rather than looping, lets the caller save the next
        page token after each page: that is what makes the backfill resumable.
        """
        params = {"part": "contentDetails", "playlistId": playlist_id, "maxResults": MAX_IDS_PER_CALL}
        if page_token:
            params["pageToken"] = page_token
        data = self.get("playlistItems", params)
        return PlaylistPage(
            video_ids=[item["contentDetails"]["videoId"] for item in data.get("items", [])],
            next_page_token=data.get("nextPageToken"),
            total_results=data.get("pageInfo", {}).get("totalResults"),
        )

    def get_videos(self, video_ids: Iterable[str], parts: str = VIDEO_PARTS) -> list[dict]:
        """videos.list in batches of 50. Private or deleted videos are simply absent."""
        videos: list[dict] = []
        for batch in chunked(video_ids, MAX_IDS_PER_CALL):
            data = self.get("videos", {"part": parts, "id": ",".join(batch)})
            videos.extend(data.get("items", []))
        return videos


def _error_reason(response: requests.Response) -> tuple[str, str]:
    try:
        error = response.json().get("error", {})
        reason = (error.get("errors") or [{}])[0].get("reason", "unknown")
        return reason, error.get("message", "")
    except ValueError:
        return "unknown", response.text[:200]
