"""Measure enqueue, claim and end-to-end speed.

    PGQUEUE_DSN=... python benchmarks/throughput.py [--jobs 10000] [--history 1000000]

It uses a schema of its own and drops it at the end, so real jobs are never touched.
"""

import argparse
import os
import statistics
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta

import psycopg
from psycopg.conninfo import make_conninfo

from pgqueue import Tasks, Worker, enqueue, migrate
from pgqueue import queue as q

SCHEMA = "pgqueue_benchmark"
LEASE = timedelta(seconds=30)


def fill(conn: psycopg.Connection, jobs: int) -> None:
    conn.execute(
        "INSERT INTO pgqueue_job (task) SELECT 'noop' FROM generate_series(1, %s)", (jobs,)
    )
    conn.execute("VACUUM ANALYZE pgqueue_job")


def drain(dsn: str, batch: int) -> tuple[int, list[float]]:
    done, waits = 0, []
    with psycopg.connect(dsn, autocommit=True) as conn:
        while True:
            started = time.perf_counter()
            jobs = q.claim(conn, ["default"], "bench", LEASE, batch)
            waits.append(time.perf_counter() - started)
            if not jobs:
                return done, waits
            for job in jobs:
                q.complete(conn, job)
            done += len(jobs)


def report(name: str, jobs: int, work: Callable[[], object]) -> None:
    started = time.perf_counter()
    work()
    seconds = time.perf_counter() - started
    print(f"{name:44} {jobs / seconds:9,.0f} jobs/s")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--jobs", type=int, default=10_000)
    parser.add_argument("--history", type=int, default=1_000_000)
    args = parser.parse_args()
    base = os.environ["PGQUEUE_DSN"]
    dsn = make_conninfo(base, options=f"-c search_path={SCHEMA}")
    with psycopg.connect(base, autocommit=True) as admin:
        admin.execute(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")
        admin.execute(f"CREATE SCHEMA {SCHEMA}")
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            migrate(conn)
            print(conn.execute("SHOW server_version").fetchone()[0], f"{args.jobs:,} jobs")
            report(
                "enqueue, one transaction each",
                args.jobs,
                lambda: [enqueue(conn, "noop") for _ in range(args.jobs)],
            )
            conn.execute("TRUNCATE pgqueue_job")
            for history in (0, args.history):
                if history:
                    conn.execute(
                        "INSERT INTO pgqueue_job (task, state, finished_at)"
                        " SELECT 'old', 'done', now() FROM generate_series(1, %s)",
                        (history,),
                    )
                for workers in (1, 4, 8):
                    fill(conn, args.jobs)
                    started = time.perf_counter()
                    with ThreadPoolExecutor(workers) as threads:
                        parts = list(threads.map(lambda _: drain(dsn, 1), range(workers)))
                    seconds = time.perf_counter() - started
                    assert sum(done for done, _ in parts) == args.jobs
                    waits = sorted(w * 1000 for _, part in parts for w in part)
                    print(
                        f"claim + complete, {workers} connections, {history:>9,} old jobs"
                        f" {args.jobs / seconds:9,.0f} jobs/s"
                        f"   claim p50 {statistics.median(waits):.2f} ms"
                        f"  p99 {waits[int(len(waits) * 0.99)]:.2f} ms"
                    )
            fill(conn, args.jobs)
            tasks = Tasks()
            tasks.task("noop")(lambda: None)
            worker = Worker(dsn, tasks, concurrency=8)
            report("full worker, 8 threads", args.jobs, lambda: worker.run(until_empty=True))
    finally:
        with psycopg.connect(base, autocommit=True) as admin:
            admin.execute(f"DROP SCHEMA {SCHEMA} CASCADE")


if __name__ == "__main__":
    main()
