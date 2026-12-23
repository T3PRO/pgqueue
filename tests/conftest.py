import os
from collections.abc import Callable, Iterator
from typing import Any
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo

from pgqueue import migrate

SERVER = os.environ.get("PGQUEUE_TEST_DSN", "postgresql://postgres:dev@127.0.0.1:55432/postgres")
Connect = Callable[[], psycopg.Connection[Any]]


@pytest.fixture(scope="session")
def database() -> Iterator[str]:
    """A new database for each test run, so that several runs can share one server."""
    name = f"pgqueue_test_{uuid4().hex[:10]}"
    with psycopg.connect(SERVER, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        yield make_conninfo(SERVER, dbname=name)
        admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))


@pytest.fixture
def dsn(database: str) -> str:
    with psycopg.connect(database, autocommit=True) as conn:
        migrate(conn)
        conn.execute("TRUNCATE pgqueue_job, pgqueue_schedule RESTART IDENTITY")
    return database


@pytest.fixture
def connect(dsn: str) -> Iterator[Connect]:
    opened: list[psycopg.Connection[Any]] = []

    def make() -> psycopg.Connection[Any]:
        opened.append(psycopg.connect(dsn, autocommit=True))
        return opened[-1]

    yield make
    for conn in opened:
        conn.close()


@pytest.fixture
def conn(connect: Connect) -> psycopg.Connection[Any]:
    return connect()
