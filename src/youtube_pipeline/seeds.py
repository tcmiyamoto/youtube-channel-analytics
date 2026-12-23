"""Read and validate the hand-curated artist seed list."""

from __future__ import annotations

import csv
from dataclasses import dataclass
from pathlib import Path

GENRES = {"pop", "hip hop", "r&b", "rock", "latin", "k-pop", "country", "electronic"}


@dataclass(frozen=True)
class Artist:
    artist_name: str
    channel_handle: str
    primary_genre: str


def read_artists(path: Path) -> list[Artist]:
    """Load artists.csv, failing loudly on bad rows rather than silently skipping them."""
    with open(path, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))

    artists: list[Artist] = []
    seen_handles: set[str] = set()
    for line_no, row in enumerate(rows, start=2):  # line 1 is the header
        artist = Artist(
            artist_name=row["artist_name"].strip(),
            channel_handle=row["channel_handle"].strip(),
            primary_genre=row["primary_genre"].strip().lower(),
        )
        if not artist.channel_handle.startswith("@"):
            raise ValueError(f"{path}:{line_no}: handle must start with '@': {artist.channel_handle}")
        if artist.primary_genre not in GENRES:
            raise ValueError(f"{path}:{line_no}: unknown genre {artist.primary_genre!r}")
        if artist.channel_handle.lower() in seen_handles:
            raise ValueError(f"{path}:{line_no}: duplicate handle {artist.channel_handle}")
        seen_handles.add(artist.channel_handle.lower())
        artists.append(artist)
    return artists
