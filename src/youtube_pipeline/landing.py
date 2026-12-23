"""Local landing zone: raw API responses are written here as JSON-lines, then loaded.

Layout:

    data/landing/
        snapshot_date=2026-12-22/channels/     channels.jsonl  _manifest.json
        backfill/backfill_id=2026-12/channel_id=UC.../page_00001.jsonl ...

Files are written atomically (temp file + rename), and a redo overwrites the same file
name, so landing is idempotent too. Bronze is the record; landing is the hand-off and
lets a page be reloaded without calling the API again.
"""

from __future__ import annotations

import json
import shutil
from collections.abc import Iterable, Iterator
from datetime import date
from pathlib import Path

MANIFEST = "_manifest.json"


def source_dir(data_dir: Path, snapshot_date: date, source: str) -> Path:
    return data_dir / "landing" / f"snapshot_date={snapshot_date.isoformat()}" / source


def backfill_page_path(data_dir: Path, backfill_id: str, channel_id: str, page_number: int) -> Path:
    return (
        data_dir / "landing" / "backfill" / f"backfill_id={backfill_id}"
        / f"channel_id={channel_id}" / f"page_{page_number:05d}.jsonl"
    )


def write_jsonl(path: Path, records: Iterable[dict]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    count = 0
    with open(tmp, "w", encoding="utf-8") as f:
        for record in records:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")
            count += 1
    tmp.replace(path)  # atomic rename: readers never see a half-written file
    return count


def read_jsonl(path: Path) -> Iterator[dict]:
    with open(path, encoding="utf-8") as f:
        for line in f:
            if line.strip():
                yield json.loads(line)


def write_manifest(directory: Path, manifest: dict) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    (directory / MANIFEST).write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")


def read_manifest(directory: Path) -> dict | None:
    path = directory / MANIFEST
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None


def clear(directory: Path) -> None:
    """Remove a previous attempt's files so a rerun starts clean."""
    if directory.exists():
        for child in directory.iterdir():
            child.unlink()


def prune(data_dir: Path, *, today: date, keep_days: int) -> list[date]:
    """Delete landing folders older than `keep_days` before `today`.

    Landing files are a hand-off between tasks, not the record: bronze is. Keeping a
    week allows reloading recent dates without re-calling the API. Only folders named
    exactly snapshot_date=YYYY-MM-DD are touched.
    """
    root = data_dir / "landing"
    if not root.exists():
        return []
    removed: list[date] = []
    for folder in sorted(root.glob("snapshot_date=*")):
        try:
            folder_date = date.fromisoformat(folder.name.removeprefix("snapshot_date="))
        except ValueError:
            continue  # not one of ours; leave it alone
        if folder.is_dir() and (today - folder_date).days > keep_days:
            shutil.rmtree(folder)
            removed.append(folder_date)
    return removed
