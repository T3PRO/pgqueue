import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import psycopg

from pgqueue import enqueue, stats

JOBS = 400
KILLS = 6


def start(dsn: str) -> subprocess.Popen[bytes]:
    command = [sys.executable, "-m", "pgqueue.cli", "worker", "tests.chaos_tasks:tasks"]
    return subprocess.Popen(
        [*command, "--lease", "1", "--concurrency", "4"],
        env={**os.environ, "PGQUEUE_DSN": dsn},
        cwd=Path(__file__).parent.parent,
        stderr=subprocess.DEVNULL,
    )


def test_no_job_is_lost_when_workers_are_killed(dsn: str, conn: psycopg.Connection[Any]) -> None:
    conn.execute("DROP TABLE IF EXISTS effect")
    conn.execute("CREATE TABLE effect (number int NOT NULL)")
    for number in range(JOBS):
        enqueue(conn, "record", {"number": number}, max_attempts=20)
    workers = [start(dsn) for _ in range(2)]
    interrupted = 0
    try:
        for _ in range(KILLS):
            deadline = time.monotonic() + 10
            victim = workers.pop(0)
            while time.monotonic() < deadline:
                held = conn.execute(
                    "SELECT count(*) FROM pgqueue_job WHERE state = 'running' AND worker LIKE %s",
                    (f"%:{victim.pid}:%",),
                ).fetchone()
                if held and held[0]:
                    interrupted += held[0]
                    break
                time.sleep(0.005)
            victim.kill()
            victim.wait()
            workers.append(start(dsn))
        deadline = time.monotonic() + 40
        while stats(conn)[0]["done"] < JOBS and time.monotonic() < deadline:
            time.sleep(0.1)
    finally:
        for worker in workers:
            worker.terminate()
        codes = [worker.wait(15) for worker in workers]
    row = conn.execute("SELECT count(*), count(DISTINCT number) FROM effect").fetchone()
    assert row
    print(f"{interrupted} jobs interrupted, {row[0] - row[1]} ran twice, {JOBS - row[1]} lost")
    assert interrupted > 0
    assert row[1] == JOBS
    assert stats(conn)[0]["done"] == JOBS
    assert codes == [0, 0]
