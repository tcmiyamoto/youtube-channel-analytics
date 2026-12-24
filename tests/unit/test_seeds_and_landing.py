"""Seed validation and the landing zone's file handling."""

from datetime import date

import pytest

from youtube_pipeline import landing
from youtube_pipeline.config import PROJECT_ROOT
from youtube_pipeline.seeds import CHANNEL_TYPES, read_channels

HEADER = "rank,channel_id,channel_name,channel_type,primary_language,country\n"
GOOD_ID = "UC" + "x" * 22


def write_seed(tmp_path, *rows):
    path = tmp_path / "channels.csv"
    path.write_text(HEADER + "".join(r + "\n" for r in rows), encoding="utf-8")
    return path


# ---- seeds -----------------------------------------------------------------


def test_real_seed_file_has_50_valid_channels_in_rank_order():
    channels = read_channels(PROJECT_ROOT / "dbt" / "seeds" / "seed_channels.csv")
    assert len(channels) == 50
    assert [c.rank for c in channels] == list(range(1, 51))
    assert {c.channel_type for c in channels} <= CHANNEL_TYPES


def test_seeds_are_returned_sorted_by_rank(tmp_path):
    other_id = "UC" + "y" * 22
    path = write_seed(tmp_path, f"2,{other_id},B,kids,en,US", f"1,{GOOD_ID},A,creator,en,US")
    assert [c.channel_name for c in read_channels(path)] == ["A", "B"]


@pytest.mark.parametrize(
    ("row", "error"),
    [
        ("1,@MrBeast,MrBeast,creator,en,US", "not a channel ID"),  # a handle, not an ID
        (f"1,{GOOD_ID},MrBeast,influencer,en,US", "unknown channel_type"),
    ],
)
def test_bad_seed_rows_fail_loudly(tmp_path, row, error):
    with pytest.raises(ValueError, match=error):
        read_channels(write_seed(tmp_path, row))


def test_duplicate_channel_ids_fail(tmp_path):
    path = write_seed(tmp_path, f"1,{GOOD_ID},A,creator,en,US", f"2,{GOOD_ID},A again,creator,en,US")
    with pytest.raises(ValueError, match="duplicate"):
        read_channels(path)


# ---- landing ---------------------------------------------------------------


def test_jsonl_round_trip_keeps_unicode(tmp_path):
    records = [{"title": "김프로KIMPRO 🤔"}, {"title": "Baby Shark"}]
    path = tmp_path / "out" / "page.jsonl"
    assert landing.write_jsonl(path, records) == 2
    assert list(landing.read_jsonl(path)) == records
    assert "김프로" in path.read_text(encoding="utf-8")  # stored readable, not \\u escaped


def test_write_leaves_no_temp_file_behind(tmp_path):
    landing.write_jsonl(tmp_path / "page.jsonl", [{"a": 1}])
    assert [p.name for p in tmp_path.iterdir()] == ["page.jsonl"]


def test_backfill_page_path_layout(tmp_path):
    path = landing.backfill_page_path(tmp_path, "2026-12", GOOD_ID, 7)
    assert path.relative_to(tmp_path).as_posix() == (
        f"landing/backfill/backfill_id=2026-12/channel_id={GOOD_ID}/page_00007.jsonl"
    )


def test_prune_removes_only_old_snapshot_folders(tmp_path):
    root = tmp_path / "landing"
    for name in ["snapshot_date=2026-12-01", "snapshot_date=2026-12-20", "snapshot_date=oops", "backfill"]:
        (root / name).mkdir(parents=True)

    removed = landing.prune(tmp_path, today=date(2026, 12, 23), keep_days=7)

    assert removed == [date(2026, 12, 1)]
    assert sorted(p.name for p in root.iterdir()) == ["backfill", "snapshot_date=2026-12-20", "snapshot_date=oops"]
