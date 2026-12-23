"""Phase 1 smoke test for the YouTube Data API v3.

Standalone (no Airflow, no Docker). It checks that:
  1. The API key in .env works.
  2. We can resolve an artist channel by handle and read its recent uploads.
  3. The Music "mostPopular" chart (videoCategoryId=10, US) still returns results.
     YouTube retired its Trending page in July 2025, so this needs confirming.

Every call below costs 1 quota unit. search.list (100 units) is never used.

Usage:
    .venv/bin/python scripts/smoke_test.py               # default handle
    .venv/bin/python scripts/smoke_test.py @BadBunnyPR   # any channel handle
"""

from __future__ import annotations

import os
import re
import sys

import requests
from dotenv import load_dotenv

API_BASE = "https://www.googleapis.com/youtube/v3"
DEFAULT_HANDLE = "@TaylorSwift"
VIDEOS_TO_SHOW = 5
CHART_MAX_PAGES = 4  # 4 pages x 50 = up to 200 chart videos

quota_used = 0


class YouTubeAPIError(Exception):
    pass


def api_get(endpoint: str, params: dict, api_key: str) -> dict:
    """GET one API endpoint and count its quota cost.

    Error messages deliberately leave out the request URL: it holds the API key,
    and requests' built-in exception messages would print it.
    """
    global quota_used
    response = requests.get(
        f"{API_BASE}/{endpoint}", params={**params, "key": api_key}, timeout=30
    )
    quota_used += 1  # The API charges for the call even when it fails.

    if response.status_code != 200:
        try:
            error = response.json().get("error", {})
            reason = (error.get("errors") or [{}])[0].get("reason", "unknown")
            message = error.get("message", "")
        except ValueError:
            reason, message = "unknown", response.text[:200]
        raise YouTubeAPIError(
            f"{endpoint} failed: HTTP {response.status_code} ({reason}) {message}"
        )
    return response.json()


def iso8601_duration_to_seconds(duration: str) -> int:
    """Convert an ISO 8601 duration such as 'PT3M45S' or 'PT1H2M' to seconds."""
    match = re.fullmatch(
        r"P(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?)?", duration or ""
    )
    if not match:
        return 0
    days, hours, minutes, seconds = (int(part or 0) for part in match.groups())
    return days * 86400 + hours * 3600 + minutes * 60 + seconds


def format_duration(seconds: int) -> str:
    minutes, secs = divmod(seconds, 60)
    hours, minutes = divmod(minutes, 60)
    return f"{hours}:{minutes:02d}:{secs:02d}" if hours else f"{minutes}:{secs:02d}"


def stat(video: dict, key: str) -> str:
    """Format a statistic. Likes can be hidden by the uploader; show n/a."""
    value = video.get("statistics", {}).get(key)
    return f"{int(value):,}" if value is not None else "n/a"


def print_video_table(videos: list[dict], ranked: bool = False) -> None:
    print(f"  {'#':>3}  {'views':>15}  {'likes':>12}  {'length':>8}  title")
    for i, video in enumerate(videos, start=1):
        snippet = video["snippet"]
        seconds = iso8601_duration_to_seconds(video["contentDetails"]["duration"])
        title = snippet["title"][:60]
        if ranked:
            title = f"{title}  [{snippet['channelTitle']}]"
        print(
            f"  {i:>3}  {stat(video, 'viewCount'):>15}  {stat(video, 'likeCount'):>12}"
            f"  {format_duration(seconds):>8}  {title}"
        )


def check_artist_channel(handle: str, api_key: str) -> None:
    print(f"\n=== 1. Artist channel: {handle} ===")

    # channels.list: resolve the handle and find the channel's uploads playlist.
    data = api_get(
        "channels",
        {"part": "snippet,statistics,contentDetails,topicDetails", "forHandle": handle},
        api_key,
    )
    if not data.get("items"):
        print(f"  No channel found for handle {handle}.")
        return
    channel = data["items"][0]
    uploads_playlist = channel["contentDetails"]["relatedPlaylists"]["uploads"]
    stats = channel["statistics"]
    topics = channel.get("topicDetails", {}).get("topicCategories", [])

    print(f"  Channel:      {channel['snippet']['title']} ({channel['id']})")
    print(f"  Subscribers:  {int(stats.get('subscriberCount', 0)):,}")
    print(f"  Total views:  {int(stats.get('viewCount', 0)):,}")
    print(f"  Video count:  {int(stats.get('videoCount', 0)):,}")
    print(f"  API topics:   {', '.join(t.rsplit('/', 1)[-1] for t in topics) or 'none'}")

    # playlistItems.list: newest uploads first. One page is enough for a smoke test.
    data = api_get(
        "playlistItems",
        {"part": "contentDetails", "playlistId": uploads_playlist, "maxResults": VIDEOS_TO_SHOW},
        api_key,
    )
    video_ids = [item["contentDetails"]["videoId"] for item in data.get("items", [])]

    # videos.list: stats and duration for those IDs (up to 50 IDs per call).
    data = api_get(
        "videos",
        {"part": "snippet,contentDetails,statistics", "id": ",".join(video_ids)},
        api_key,
    )
    print(f"\n  {len(data.get('items', []))} most recent uploads:")
    print_video_table(data.get("items", []))


def check_music_chart(api_key: str) -> None:
    print("\n=== 2. Music chart (mostPopular, videoCategoryId=10, US) ===")

    videos: list[dict] = []
    page_token = None
    pages = 0
    while pages < CHART_MAX_PAGES:
        params = {
            "part": "snippet,contentDetails,statistics",
            "chart": "mostPopular",
            "videoCategoryId": "10",
            "regionCode": "US",
            "maxResults": 50,
        }
        if page_token:
            params["pageToken"] = page_token
        data = api_get("videos", params, api_key)
        pages += 1
        videos.extend(data.get("items", []))
        page_token = data.get("nextPageToken")
        if not page_token:
            break

    print(f"  Videos returned: {len(videos)} (across {pages} page(s))")
    if not videos:
        print("  WARNING: chart returned no videos. The endpoint may no longer work.")
        return

    # Sanity checks for "junk": every video should be in category 10 (Music).
    non_music = [v for v in videos if v["snippet"].get("categoryId") != "10"]
    shorts = [
        v for v in videos
        if iso8601_duration_to_seconds(v["contentDetails"]["duration"]) <= 60
    ]
    channels = {v["snippet"]["channelId"] for v in videos}
    print(f"  Not in Music category: {len(non_music)}")
    print(f"  Shorts (<= 60s):       {len(shorts)}")
    print(f"  Distinct channels:     {len(channels)}")

    print("\n  Top 5:")
    print_video_table(videos[:5], ranked=True)


def main() -> int:
    load_dotenv()
    api_key = os.getenv("YOUTUBE_API_KEY", "").strip()
    if not api_key:
        print("YOUTUBE_API_KEY is not set. Copy .env.example to .env and add your key.")
        return 1

    handle = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_HANDLE
    if not handle.startswith("@"):
        handle = f"@{handle}"

    exit_code = 0
    try:
        check_artist_channel(handle, api_key)
        check_music_chart(api_key)
    except YouTubeAPIError as exc:
        print(f"\nAPI ERROR: {exc}")
        exit_code = 1
    except requests.RequestException as exc:
        # Print only the exception type: its message can contain the URL (and key).
        print(f"\nNETWORK ERROR: {type(exc).__name__}")
        exit_code = 1

    print(f"\n=== Quota units used this run: {quota_used} (daily limit 10,000) ===")
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
