"""Settings read from environment variables (and .env when running locally)."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]

# Names one complete pass over every seed channel. A future re-backfill gets a new ID,
# so its rows sit beside this one's instead of mixing with them.
DEFAULT_BACKFILL_ID = "2026-12"


@dataclass(frozen=True)
class Settings:
    # repr=False keeps secrets out of logs and tracebacks if a Settings object is printed.
    youtube_api_key: str = field(repr=False)
    quota_cap_per_run: int
    landing_retention_days: int
    incremental_stats_days: int
    backfill_id: str
    data_dir: Path
    seeds_path: Path
    warehouse_host: str
    warehouse_port: int
    warehouse_db: str
    warehouse_user: str
    warehouse_password: str = field(repr=False)

    def warehouse_connect_kwargs(self) -> dict:
        return {
            "host": self.warehouse_host,
            "port": self.warehouse_port,
            "dbname": self.warehouse_db,
            "user": self.warehouse_user,
            "password": self.warehouse_password,
        }


def load_settings() -> Settings:
    """Build Settings from the environment.

    Locally, values come from the project's .env. Inside Docker, docker-compose passes
    the same .env in and overrides the warehouse host/port to reach the container.
    """
    load_dotenv(PROJECT_ROOT / ".env")
    return Settings(
        youtube_api_key=os.environ.get("YOUTUBE_API_KEY", "").strip(),
        quota_cap_per_run=int(os.environ.get("YOUTUBE_QUOTA_CAP_PER_RUN", "9000")),
        landing_retention_days=int(os.environ.get("LANDING_RETENTION_DAYS", "7")),
        incremental_stats_days=int(os.environ.get("INCREMENTAL_STATS_DAYS", "30")),
        backfill_id=os.environ.get("BACKFILL_ID", DEFAULT_BACKFILL_ID),
        data_dir=Path(os.environ.get("PIPELINE_DATA_DIR", PROJECT_ROOT / "data")),
        seeds_path=Path(
            os.environ.get("CHANNEL_SEEDS_PATH", PROJECT_ROOT / "dbt" / "seeds" / "seed_channels.csv")
        ),
        warehouse_host=os.environ.get("WAREHOUSE_HOST", "localhost"),
        warehouse_port=int(os.environ.get("WAREHOUSE_PORT", "5433")),
        warehouse_db=os.environ.get("WAREHOUSE_DB", "warehouse"),
        warehouse_user=os.environ.get("WAREHOUSE_USER", "warehouse"),
        warehouse_password=os.environ.get("WAREHOUSE_PASSWORD", ""),
    )
