from collections.abc import Iterator
from datetime import timedelta
from pathlib import Path
from typing import Any

import psycopg
import pytest
from fastapi.testclient import TestClient

from pgqueue import enqueue, schedule
from pgqueue import queue as q
from pgqueue.cli import main
from pgqueue.dashboard import create_app

Conn = psycopg.Connection[Any]
HEADERS = {"X-Pgqueue": "1"}


@pytest.fixture
def client(dsn: str) -> Iterator[TestClient]:
    with TestClient(create_app(dsn)) as opened:
        yield opened


def dead_job(conn: Conn) -> int:
    job_id = enqueue(conn, "t", {"a": 1}, max_attempts=1)
    q.fail(conn, q.claim(conn, ["default"], "w", timedelta(seconds=9))[0], "Traceback\nboom")
    assert job_id
    return job_id


def test_dashboard_shows_and_retries_dead_jobs(client: TestClient, conn: Conn) -> None:
    job_id = dead_job(conn)
    schedule(conn, "s", "0 1 * * *", "t")
    assert "pgqueue" in client.get("/").text
    overview = client.get("/api/overview").json()
    assert overview["queues"][0]["dead"] == 1
    assert len(overview["minutes"]) == 30
    assert sum(m["dead"] for m in overview["minutes"]) == 1
    assert overview["schedules"][0]["name"] == "s"
    assert client.get("/api/jobs").json()[0]["id"] == job_id
    assert client.post(f"/api/jobs/{job_id}/retry", headers=HEADERS).status_code == 200
    assert client.post(f"/api/jobs/{job_id}/retry", headers=HEADERS).status_code == 409


def test_retry_needs_the_header(client: TestClient, conn: Conn) -> None:
    assert client.post(f"/api/jobs/{dead_job(conn)}/retry").status_code == 403


def test_cli(dsn: str, conn: Conn, capsys: pytest.CaptureFixture[str]) -> None:
    dead_job(conn)
    assert main(["--dsn", dsn, "migrate"]) == 0
    assert main(["--dsn", dsn, "stats"]) == 0
    assert "dead=1" in capsys.readouterr().out
    assert main(["--dsn", dsn, "retry-dead"]) == 0
    assert "1 jobs queued again" in capsys.readouterr().out
    assert main(["--dsn", dsn, "purge", "--days", "0"]) == 0
    assert main(["--dsn", dsn, "worker", "tests.nothing:tasks"]) == 2
    assert main(["--dsn", dsn, "worker", "tests.conftest:SERVER"]) == 2


def test_cli_reports_a_database_that_is_down(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["--dsn", "postgresql://nobody@127.0.0.1:1/x", "stats"]) == 2
    assert "pgqueue:" in capsys.readouterr().err


def test_example_runs(
    dsn: str, conn: Conn, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    folder = Path(__file__).parent.parent / "examples"
    monkeypatch.setenv("PGQUEUE_DSN", dsn)
    monkeypatch.chdir(folder)
    exec(compile((folder / "shop.py").read_text(), "shop.py", "exec"), {"__name__": "__main__"})
    assert "400 jobs" in capsys.readouterr().out
    monkeypatch.setattr("signal.signal", lambda *_: None)
    assert main(["worker", "shop:tasks", "--until-empty"]) == 0
    row = q.stats(conn)[0]
    assert row["dead"] == 4
    assert row["done"] >= 300
