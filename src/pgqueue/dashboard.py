"""A small web dashboard: queue sizes, throughput, dead jobs and a retry button."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated, Any, Literal

from fastapi import Depends, FastAPI, Header, HTTPException, Query
from fastapi.responses import FileResponse
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from . import queue as q

PAGE = Path(__file__).parent / "web" / "index.html"


def _same_origin(x_pgqueue: Annotated[str | None, Header()] = None) -> None:
    """Browsers do not let another site add this header, so it cannot press the buttons."""
    if x_pgqueue != "1":
        raise HTTPException(403, "the X-Pgqueue header is missing")


def create_app(dsn: str) -> FastAPI:
    pool: ConnectionPool[Any] = ConnectionPool(
        dsn, min_size=1, max_size=4, open=False, kwargs={"autocommit": True}
    )

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        pool.open()
        yield
        pool.close()

    app = FastAPI(title="pgqueue", lifespan=lifespan)

    @app.get("/", include_in_schema=False)
    def page() -> FileResponse:
        return FileResponse(PAGE)

    @app.get("/api/overview")
    def overview() -> dict[str, Any]:
        with pool.connection() as conn, conn.cursor(row_factory=dict_row) as cursor:
            minutes = cursor.execute(
                """
                SELECT m AS minute, count(j.id) FILTER (WHERE j.state = 'done') AS done,
                       count(j.id) FILTER (WHERE j.state = 'dead') AS dead
                FROM generate_series(date_trunc('minute', now()) - interval '29 minutes',
                                     date_trunc('minute', now()), interval '1 minute') AS m
                LEFT JOIN pgqueue_job j ON j.state IN ('done', 'dead')
                     AND j.finished_at >= m AND j.finished_at < m + interval '1 minute'
                GROUP BY m ORDER BY m
                """
            ).fetchall()
            schedules = cursor.execute(
                "SELECT name, cron, timezone, task, next_run FROM pgqueue_schedule ORDER BY name"
            ).fetchall()
            return {"queues": q.stats(conn), "minutes": minutes, "schedules": schedules}

    @app.get("/api/jobs")
    def jobs(
        state: Literal["queued", "running", "done", "dead"] = "dead",
        limit: Annotated[int, Query(ge=1, le=200)] = 50,
    ) -> list[dict[str, Any]]:
        with pool.connection() as conn, conn.cursor(row_factory=dict_row) as cursor:
            rows: list[dict[str, Any]] = cursor.execute(
                """
                SELECT id, queue, task, payload, attempts, max_attempts, last_error, created_at,
                       run_at, finished_at, worker
                FROM pgqueue_job WHERE state = %s ORDER BY id DESC LIMIT %s
                """,
                (state, limit),
            ).fetchall()
        return rows

    @app.post("/api/jobs/{job_id}/retry", dependencies=[Depends(_same_origin)])
    def retry(job_id: int) -> dict[str, int]:
        with pool.connection() as conn:
            if not q.retry_dead(conn, [job_id]):
                raise HTTPException(409, "this job is not dead, or its unique key is active again")
        return {"id": job_id}

    return app
