"""Read and validate the hand-curated channel seed list (dbt/seeds/seed_channels.csv)."""

from __future__ import annotations

import csv
import re
from dataclasses import dataclass
from pathlib import Path

# Hand-tagged, because the API has no clean "kind of channel" field.
# Keep in sync with the accepted_values test in dbt/seeds/_seeds.yml.
CHANNEL_TYPES = {
    "creator", "kids", "music_label", "music_artist", "sports",
    "how_to", "film", "faith", "gaming",
}
CHANNEL_ID_PATTERN = re.compile(r"^UC[A-Za-z0-9_-]{22}$")


@dataclass(frozen=True)
class SeedChannel:
    rank: int
    channel_id: str
    channel_name: str
    channel_type: str
    primary_language: str
    country: str


def read_channels(path: Path) -> list[SeedChannel]:
    """Load seed_channels.csv in rank order, failing loudly on bad rows rather than skipping them."""
    with open(path, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))

    channels: list[SeedChannel] = []
    seen_ids: set[str] = set()
    for line_no, row in enumerate(rows, start=2):  # line 1 is the header
        channel = SeedChannel(
            rank=int(row["rank"]),
            channel_id=row["channel_id"].strip(),
            channel_name=row["channel_name"].strip(),
            channel_type=row["channel_type"].strip(),
            primary_language=row["primary_language"].strip(),
            country=row["country"].strip(),
        )
        if not CHANNEL_ID_PATTERN.match(channel.channel_id):
            raise ValueError(f"{path}:{line_no}: not a channel ID: {channel.channel_id!r}")
        if channel.channel_type not in CHANNEL_TYPES:
            raise ValueError(f"{path}:{line_no}: unknown channel_type {channel.channel_type!r}")
        if channel.channel_id in seen_ids:
            raise ValueError(f"{path}:{line_no}: duplicate channel_id {channel.channel_id}")
        seen_ids.add(channel.channel_id)
        channels.append(channel)
    return sorted(channels, key=lambda c: c.rank)
