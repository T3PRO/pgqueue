"""Everything that touches the job table. Every state change is one SQL statement."""

from __future__ import annotations

import random
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from importlib.resources import files
from typing import Any, LiteralString
from uuid import UUID, uuid4

from psycopg import Connection
from psycopg.rows import class_row
from psycopg.types.json import Jsonb

from .cron import Cron

CHANNEL = "pgqueue"
Conn = Connection[Any]


@dataclass(frozen=True)
class Job:
    id: int
    queue: str
    task: str
    payload: dict[str, Any]
    attempts: int
    max_attempts: int
    lease_token: UUID


def migrate(conn: Conn) -> None:
    """Create the tables. Safe to run at every start, also from several processes at once."""
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(hashtext('pgqueue-migrate'))")
        conn.execute(files("pgqueue").joinpath("schema.sql").read_bytes())


def enqueue(
    conn: Conn,
    task: str,
    payload: dict[str, Any] | None = None,
    *,
    queue: str = "default",
    priority: int = 0,
    run_at: datetime | None = None,
    delay: timedelta | None = None,
    max_attempts: int = 5,
    unique_key: str | None = None,
) -> int | None:
    """Add a job inside the caller's transaction: if that rolls back, the job never existed.

    Returns None when a job with the same unique_key is already waiting or running.
    """
    if run_at and delay:
        raise ValueError("give run_at or delay, not both")
    row = conn.execute(
        """
        INSERT INTO pgqueue_job (queue, task, payload, priority, run_at, max_attempts, unique_key)
        VALUES (%s, %s, %s, %s, coalesce(%s::timestamptz, now() + %s::interval, now()), %s, %s)
        ON CONFLICT (unique_key) WHERE state IN ('queued', 'running') DO NOTHING
        RETURNING id
        """,
        (queue, task, Jsonb(payload or {}), priority, run_at, delay, max_attempts, unique_key),
    ).fetchone()
    if row is None:
        return None
    conn.execute("SELECT pg_notify(%s, %s)", (CHANNEL, queue))
    return int(row[0])


def claim(
    conn: Conn, queues: Sequence[str], worker: str, lease: timedelta, limit: int = 1
) -> list[Job]:
    """Take up to `limit` ready jobs. SKIP LOCKED means that workers never wait for each other."""
    with conn.cursor(row_factory=class_row(Job)) as cursor:
        return cursor.execute(
            """
            WITH next AS MATERIALIZED (
                SELECT id FROM pgqueue_job
                WHERE state = 'queued' AND queue = ANY(%s) AND run_at <= now()
                ORDER BY priority DESC, run_at, id
                LIMIT %s
                FOR UPDATE SKIP LOCKED
            )
            UPDATE pgqueue_job AS job
            SET state = 'running', attempts = job.attempts + 1, lease_token = gen_random_uuid(),
                lease_until = now() + %s, worker = %s
            FROM next WHERE job.id = next.id
            RETURNING job.id, job.queue, job.task, job.payload, job.attempts, job.max_attempts,
                      job.lease_token
            """,
            (list(queues), limit, lease, worker),
        ).fetchall()


def _owned(conn: Conn, sql: LiteralString, values: Sequence[Any] | Mapping[str, Any]) -> bool:
    return conn.execute(sql, values).rowcount == 1


def heartbeat(conn: Conn, job: Job, lease: timedelta) -> bool:
    """Extend the lease. False means that another worker owns the job now."""
    return _owned(
        conn,
        "UPDATE pgqueue_job SET lease_until = now() + %s WHERE id = %s AND lease_token = %s",
        (lease, job.id, job.lease_token),
    )


def complete(conn: Conn, job: Job, result: Any = None) -> bool:
    """Mark the job done. The token check stops a worker that lost its lease."""
    return _owned(
        conn,
        """
        UPDATE pgqueue_job
        SET state = 'done', result = %s, finished_at = now(), lease_token = NULL,
            lease_until = NULL, last_error = NULL
        WHERE id = %s AND lease_token = %s
        """,
        (Jsonb(result), job.id, job.lease_token),
    )


def backoff(attempt: int, base: float = 2.0, cap: float = 3600.0) -> timedelta:
    """Exponential delay with full jitter, so that failed jobs do not all return together."""
    return timedelta(seconds=random.uniform(0, min(cap, base * 2 ** (attempt - 1))))


def fail(conn: Conn, job: Job, error: str, *, retry: bool = True) -> bool:
    """Schedule another attempt, or move the job to the dead state when none are left."""
    again = retry and job.attempts < job.max_attempts
    return _owned(
        conn,
        """
        UPDATE pgqueue_job
        SET state = CASE WHEN %(again)s THEN 'queued' ELSE 'dead' END,
            run_at = CASE WHEN %(again)s THEN now() + %(wait)s ELSE run_at END,
            finished_at = CASE WHEN %(again)s THEN NULL ELSE now() END,
            last_error = %(error)s, lease_token = NULL, lease_until = NULL
        WHERE id = %(id)s AND lease_token = %(token)s
        """,
        {
            "again": again,
            "wait": backoff(job.attempts),
            "error": error[-4000:],
            "id": job.id,
            "token": job.lease_token,
        },
    )


def release_expired(conn: Conn) -> int:
    """Return jobs whose worker died. A job that keeps killing its worker ends up dead."""
    return conn.execute(
        """
        UPDATE pgqueue_job
        SET state = CASE WHEN attempts < max_attempts THEN 'queued' ELSE 'dead' END,
            finished_at = CASE WHEN attempts < max_attempts THEN NULL ELSE now() END,
            last_error = 'lease expired: the worker stopped responding',
            lease_token = NULL, lease_until = NULL
        WHERE id IN (
            SELECT id FROM pgqueue_job
            WHERE state = 'running' AND lease_until < now()
            FOR UPDATE SKIP LOCKED
        )
        """
    ).rowcount


def retry_dead(conn: Conn, ids: Sequence[int] | None = None) -> int:
    """Give dead jobs a fresh set of attempts. Skips one whose unique_key is active again."""
    return conn.execute(
        """
        UPDATE pgqueue_job AS job
        SET state = 'queued', attempts = 0, run_at = now(), finished_at = NULL
        WHERE state = 'dead' AND (%(ids)s::bigint[] IS NULL OR id = ANY(%(ids)s))
          AND (unique_key IS NULL OR id = (
              SELECT max(d.id) FROM pgqueue_job d
              WHERE d.unique_key = job.unique_key AND d.state = 'dead'
          ) AND NOT EXISTS (
              SELECT 1 FROM pgqueue_job a
              WHERE a.unique_key = job.unique_key AND a.state IN ('queued', 'running')
          ))
        """,
        {"ids": list(ids) if ids is not None else None},
    ).rowcount


def purge(conn: Conn, older_than: timedelta) -> int:
    """Delete finished jobs. Dead jobs stay until someone looks at them."""
    return conn.execute(
        "DELETE FROM pgqueue_job WHERE state = 'done' AND finished_at < now() - %s", (older_than,)
    ).rowcount


def schedule(
    conn: Conn,
    name: str,
    cron: str,
    task: str,
    payload: dict[str, Any] | None = None,
    *,
    queue: str = "default",
    timezone: str = "UTC",
) -> datetime:
    """Create or change a recurring job. An unchanged schedule keeps its next run."""
    next_run = Cron.parse(cron).after(datetime.now(UTC), timezone)
    row = conn.execute(
        """
        INSERT INTO pgqueue_schedule AS s (name, cron, timezone, queue, task, payload, next_run)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (name) DO UPDATE
        SET cron = excluded.cron, timezone = excluded.timezone, queue = excluded.queue,
            task = excluded.task, payload = excluded.payload,
            next_run = CASE WHEN (s.cron, s.timezone) = (excluded.cron, excluded.timezone)
                            THEN s.next_run ELSE excluded.next_run END
        RETURNING next_run
        """,
        (name, cron, timezone, queue, task, Jsonb(payload or {}), next_run),
    ).fetchone()
    assert row is not None
    return row[0]  # type: ignore[no-any-return]


def run_schedules(conn: Conn) -> int:
    """Enqueue every schedule that is due. Runs missed while nothing was up become one job."""
    with conn.transaction():
        due = conn.execute(
            """
            SELECT name, cron, timezone, queue, task, payload, now() FROM pgqueue_schedule
            WHERE next_run <= now() ORDER BY name FOR UPDATE SKIP LOCKED
            """
        ).fetchall()
        for name, cron, timezone, queue, task, payload, now in due:
            enqueue(conn, task, payload, queue=queue, unique_key=f"schedule:{name}")
            conn.execute(
                "UPDATE pgqueue_schedule SET next_run = %s WHERE name = %s",
                (Cron.parse(cron).after(now, timezone), name),
            )
    return len(due)


def stats(conn: Conn) -> list[dict[str, Any]]:
    rows = conn.execute(
        """
        SELECT queue,
               count(*) FILTER (WHERE state = 'queued'),
               count(*) FILTER (WHERE state = 'running'),
               count(*) FILTER (WHERE state = 'done'),
               count(*) FILTER (WHERE state = 'dead'),
               coalesce(extract(epoch FROM now() - min(run_at)
                   FILTER (WHERE state = 'queued' AND run_at <= now())), 0)::float
        FROM pgqueue_job GROUP BY queue ORDER BY queue
        """
    ).fetchall()
    names = ("queue", "queued", "running", "done", "dead", "oldest_wait_seconds")
    return [dict(zip(names, row, strict=True)) for row in rows]


def new_worker_name(host: str, pid: int) -> str:
    return f"{host}:{pid}:{uuid4().hex[:6]}"
