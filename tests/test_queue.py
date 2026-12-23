from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from typing import Any

import psycopg
import pytest

from pgqueue import enqueue, migrate, purge, retry_dead, schedule, stats
from pgqueue import queue as q

from .conftest import Connect

Conn = psycopg.Connection[Any]
LEASE = timedelta(seconds=30)
NONE = timedelta(0)


def take(conn: Conn, limit: int = 1, lease: timedelta = LEASE) -> list[q.Job]:
    return q.claim(conn, ["default"], "test", lease, limit)


def state(conn: Conn, job_id: int | None) -> str:
    row = conn.execute("SELECT state FROM pgqueue_job WHERE id = %s", (job_id,)).fetchone()
    return row[0] if row else "missing"


def test_job_belongs_to_the_callers_transaction(conn: Conn) -> None:
    with pytest.raises(RuntimeError), conn.transaction():
        enqueue(conn, "mail")
        raise RuntimeError("the order failed")
    assert take(conn) == []


def test_order_is_priority_then_age(conn: Conn) -> None:
    ids = [enqueue(conn, "t", priority=p) for p in (0, 5, 5, 9)]
    taken = [take(conn)[0].id for _ in ids]
    assert taken == [ids[3], ids[1], ids[2], ids[0]]


def test_delayed_job_waits(conn: Conn) -> None:
    enqueue(conn, "later", delay=timedelta(hours=1))
    assert take(conn) == []


def test_unique_key_blocks_only_while_active(conn: Conn) -> None:
    assert enqueue(conn, "report", unique_key="r1")
    assert enqueue(conn, "report", unique_key="r1") is None
    job = take(conn)[0]
    assert enqueue(conn, "report", unique_key="r1") is None
    q.complete(conn, job)
    assert enqueue(conn, "report", unique_key="r1")


def test_parallel_claims_never_share_a_job(conn: Conn, connect: Connect) -> None:
    for _ in range(400):
        enqueue(conn, "t")

    def drain(own: Conn) -> list[int]:
        taken: list[int] = []
        while jobs := take(own, limit=3):
            taken += [job.id for job in jobs]
        return taken

    with ThreadPoolExecutor(8) as threads:
        results = threads.map(drain, [connect() for _ in range(8)])
    counts = Counter(job_id for part in results for job_id in part)
    assert len(counts) == 400
    assert set(counts.values()) == {1}


def test_worker_that_lost_its_lease_cannot_finish_the_job(conn: Conn) -> None:
    job_id = enqueue(conn, "t")
    slow = take(conn, lease=NONE)[0]
    assert q.release_expired(conn) == 1
    fast = take(conn)[0]
    assert fast.id == slow.id
    assert not q.heartbeat(conn, slow, LEASE)
    assert not q.complete(conn, slow, "stale")
    assert not q.fail(conn, slow, "stale")
    assert state(conn, job_id) == "running"
    assert q.complete(conn, fast, "fresh")


def test_job_that_kills_its_workers_ends_up_dead(conn: Conn) -> None:
    job_id = enqueue(conn, "t", max_attempts=2)
    for expected in ("queued", "dead"):
        take(conn, lease=NONE)
        q.release_expired(conn)
        assert state(conn, job_id) == expected


def test_retry_waits_then_gives_up(conn: Conn) -> None:
    job_id = enqueue(conn, "t", max_attempts=2)
    q.fail(conn, take(conn)[0], "first")
    assert state(conn, job_id) == "queued"
    conn.execute("UPDATE pgqueue_job SET run_at = now()")
    q.fail(conn, take(conn)[0], "second")
    assert state(conn, job_id) == "dead"


def test_backoff_grows_and_is_capped() -> None:
    assert all(q.backoff(1).total_seconds() <= 2 for _ in range(100))
    assert max(q.backoff(5).total_seconds() for _ in range(300)) > 16
    assert all(q.backoff(40).total_seconds() <= 3600 for _ in range(100))


def test_retry_dead_respects_unique_keys(conn: Conn) -> None:
    for _ in range(2):
        enqueue(conn, "t", unique_key="k", max_attempts=1)
        q.fail(conn, take(conn)[0], "x")
    plain = enqueue(conn, "t", max_attempts=1)
    q.fail(conn, take(conn)[0], "x")
    assert retry_dead(conn, [plain]) == 1  # type: ignore[list-item]
    assert retry_dead(conn) == 1
    assert retry_dead(conn) == 0
    assert stats(conn)[0]["dead"] == 1


def test_purge_keeps_dead_jobs(conn: Conn) -> None:
    enqueue(conn, "good")
    enqueue(conn, "bad", max_attempts=1)
    good, bad = take(conn, limit=2)
    q.complete(conn, good)
    q.fail(conn, bad, "x")
    assert purge(conn, timedelta(hours=1)) == 0
    assert purge(conn, NONE) == 1
    assert stats(conn)[0]["dead"] == 1


def test_due_schedule_runs_once_with_many_workers(conn: Conn, connect: Connect) -> None:
    schedule(conn, "nightly", "0 2 * * *", "report", {"day": 1})
    conn.execute("UPDATE pgqueue_schedule SET next_run = now() - interval '3 days'")
    with ThreadPoolExecutor(6) as threads:
        assert sum(threads.map(q.run_schedules, [connect() for _ in range(6)])) == 1
    (job,) = take(conn, limit=10)
    assert (job.task, job.payload) == ("report", {"day": 1})


def test_restart_does_not_move_a_schedule(conn: Conn) -> None:
    first = schedule(conn, "s", "0 2 * * *", "t")
    conn.execute("UPDATE pgqueue_schedule SET next_run = next_run - interval '1 day'")
    assert schedule(conn, "s", "0 2 * * *", "t") == first - timedelta(days=1)
    assert schedule(conn, "s", "0 3 * * *", "t") == first + timedelta(hours=1)


def test_migrate_from_many_processes(connect: Connect) -> None:
    with ThreadPoolExecutor(6) as threads:
        list(threads.map(migrate, [connect() for _ in range(6)]))


def test_claim_uses_the_partial_index(conn: Conn) -> None:
    conn.execute(
        "INSERT INTO pgqueue_job (task, state, finished_at)"
        " SELECT 't', 'done', now() FROM generate_series(1, 20000)"
    )
    for _ in range(50):
        enqueue(conn, "t")
    conn.execute("ANALYZE pgqueue_job")
    plan = conn.execute(
        "EXPLAIN SELECT id FROM pgqueue_job WHERE state = 'queued' AND queue = ANY('{default}')"
        " AND run_at <= now() ORDER BY priority DESC, run_at, id LIMIT 1 FOR UPDATE SKIP LOCKED"
    ).fetchall()
    assert "pgqueue_job_ready" in str(plan)
