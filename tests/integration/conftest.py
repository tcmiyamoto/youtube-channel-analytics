"""Integration fixtures: a real Postgres database used only for tests.

Tests run against a separate database (default warehouse_test) on the same Postgres server,
never the real warehouse: every test drops and recreates the bronze schema. The fixture
refuses any database name that doesn't end in _test, as a guard against pointing it at
real data by mistake.

Locally this is the Docker warehouse (localhost:5433, credentials from .env).
In CI it is a Postgres service container (see .github/workflows/ci.yml).
"""

import os

import psycopg2
import pytest
from psycopg2 import sql

from youtube_pipeline import bronze
from youtube_pipeline.config import load_settings


@pytest.fixture(scope="session")
def test_db_kwargs():
    settings = load_settings()
    kwargs = settings.warehouse_connect_kwargs()
    test_db = os.environ.get("TEST_WAREHOUSE_DB", "warehouse_test")
    if not test_db.endswith("_test"):
        pytest.exit(f"TEST_WAREHOUSE_DB must end in _test (got {test_db!r}); refusing to touch it.")

    try:
        admin = psycopg2.connect(**kwargs, connect_timeout=3)
    except psycopg2.OperationalError as exc:
        pytest.skip(f"Postgres not reachable at {kwargs['host']}:{kwargs['port']} ({exc.__class__.__name__})")
    admin.autocommit = True  # CREATE DATABASE can't run inside a transaction
    with admin.cursor() as cur:
        cur.execute("select 1 from pg_database where datname = %s", (test_db,))
        if cur.fetchone() is None:
            cur.execute(sql.SQL("create database {}").format(sql.Identifier(test_db)))
    admin.close()
    return {**kwargs, "dbname": test_db}


@pytest.fixture
def conn(test_db_kwargs):
    """A connection to an empty bronze schema."""
    conn = psycopg2.connect(**test_db_kwargs)
    with conn, conn.cursor() as cur:
        cur.execute("drop schema if exists bronze cascade")
    bronze.ensure_bronze_tables(conn)
    yield conn
    conn.close()

