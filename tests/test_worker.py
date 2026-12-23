import threading
import time
from collections.abc import Callable
from datetime import timedelta
from typing import Any

import psycopg

from pgqueue import Discard, Tasks, Worker, enqueue
from pgqueue import queue as q

Conn = psycopg.Connection[Any]


def row(conn: Conn, job_id: int | None) -> tuple[Any, ...]:
    found = conn.execute(
        "SELECT state, attempts, result, last_error FROM pgqueue_job WHERE id = %s", (job_id,)
    ).fetchone()
    assert found
    return found


def wait_for(condition: Callable[[], bool], seconds: float = 10) -> None:
    end = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < end, "timed out"
        time.sleep(0.01)


def test_runs_jobs_and_stores_results(dsn: str, conn: Conn) -> None:
    tasks = Tasks()

    @tasks.task("add")
    def add(a: int, b: int) -> int:
        return a + b

    ids = [enqueue(conn, "add", {"a": n, "b": 1}) for n in range(30)]
    Worker(dsn, tasks).run(until_empty=True)
    assert [row(conn, i)[:3] for i in ids] == [("done", 1, n + 1) for n in range(30)]


def test_failures(dsn: str, conn: Conn) -> None:
    tasks = Tasks()

    @tasks.task("flaky")
    def flaky() -> None:
        raise OSError("network")

    @tasks.task("hopeless")
    def hopeless() -> None:
        raise Discard("the address does not exist")

    @tasks.task("odd")
    def odd() -> object:
        return object()

    ids = [enqueue(conn, name) for name in ("flaky", "hopeless", "missing")]
    Worker(dsn, tasks).run(until_empty=True)
    assert row(conn, ids[0])[0] == "queued"
    assert "OSError: network" in row(conn, ids[0])[3]
    assert row(conn, ids[1])[:2] == ("dead", 1)
    assert "no task named 'missing'" in row(conn, ids[2])[3]


def test_long_job_keeps_its_lease(dsn: str, conn: Conn) -> None:
    tasks = Tasks()
    calls: list[int] = []

    @tasks.task("slow")
    def slow() -> None:
        calls.append(1)
        time.sleep(1.6)

    job_id = enqueue(conn, "slow")
    lease = timedelta(seconds=0.6)
    workers = [Worker(dsn, tasks, lease=lease, poll=0.1) for _ in range(2)]
    threads = [threading.Thread(target=w.run) for w in workers]
    for thread in threads:
        thread.start()
    wait_for(lambda: row(conn, job_id)[0] == "done")
    for worker in workers:
        worker.stop()
    for thread in threads:
        thread.join(10)
    assert len(calls) == 1


def test_stop_finishes_the_current_job_and_takes_no_more(dsn: str, conn: Conn) -> None:
    tasks = Tasks()
    started = threading.Event()

    @tasks.task("work")
    def work() -> None:
        started.set()
        time.sleep(0.5)

    ids = [enqueue(conn, "work") for _ in range(2)]
    worker = Worker(dsn, tasks, concurrency=1)
    thread = threading.Thread(target=worker.run)
    thread.start()
    assert started.wait(10)
    worker.stop()
    thread.join(10)
    assert not thread.is_alive()
    assert [row(conn, i)[0] for i in ids] == ["done", "queued"]


def test_new_job_wakes_an_idle_worker(dsn: str, conn: Conn) -> None:
    tasks = Tasks()
    done = threading.Event()
    tasks.task("ping")(done.set)
    worker = Worker(dsn, tasks, poll=60)
    thread = threading.Thread(target=worker.run)
    thread.start()
    time.sleep(1)
    enqueue(conn, "ping")
    assert done.wait(3), "NOTIFY did not wake the worker"
    worker.stop()
    thread.join(10)


def test_worker_reads_only_its_queues(dsn: str, conn: Conn) -> None:
    tasks = Tasks()
    tasks.task("t")(lambda: None)
    other = enqueue(conn, "t", queue="other")
    mine = enqueue(conn, "t", queue="mine")
    Worker(dsn, tasks, queues=["mine"]).run(until_empty=True)
    assert (row(conn, other)[0], row(conn, mine)[0]) == ("queued", "done")
    assert [s["queue"] for s in q.stats(conn)] == ["mine", "other"]
