"""Runs jobs on threads, keeps their leases alive and stops cleanly."""

from __future__ import annotations

import logging
import os
import socket
import threading
import traceback
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from typing import Any

import psycopg
from psycopg_pool import ConnectionPool

from . import queue as q

log = logging.getLogger("pgqueue")
Handler = Callable[..., Any]


class Discard(Exception):
    """Raise in a task when a retry cannot help: the job goes straight to the dead state."""


class Tasks:
    """The functions that a worker may run, by name."""

    def __init__(self) -> None:
        self._handlers: dict[str, Handler] = {}

    def task(self, name: str) -> Callable[[Handler], Handler]:
        def register(handler: Handler) -> Handler:
            if name in self._handlers:
                raise ValueError(f"task {name!r} is registered twice")
            self._handlers[name] = handler
            return handler

        return register

    def run(self, job: q.Job) -> Any:
        handler = self._handlers.get(job.task)
        if handler is None:
            raise LookupError(f"no task named {job.task!r} on this worker")
        return handler(**job.payload)


class Worker:
    def __init__(
        self,
        dsn: str,
        tasks: Tasks,
        *,
        queues: Sequence[str] = ("default",),
        concurrency: int = 4,
        lease: timedelta = timedelta(seconds=30),
        poll: float = 2.0,
    ) -> None:
        if concurrency < 1:
            raise ValueError("concurrency must be at least 1")
        self.dsn = dsn
        self.tasks = tasks
        self.queues = tuple(queues)
        self.concurrency = concurrency
        self.lease = lease
        self.poll = poll
        self.name = q.new_worker_name(socket.gethostname(), os.getpid())
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._drained = threading.Event()
        self._running: dict[int, q.Job] = {}
        self._lock = threading.Lock()

    def stop(self) -> None:
        """Take no new jobs. run() returns once the current ones have finished."""
        self._stop.set()
        self._wake.set()

    def run(self, *, until_empty: bool = False) -> None:
        size = self.concurrency + 2
        with (
            ConnectionPool(
                self.dsn, min_size=2, max_size=size, kwargs={"autocommit": True}
            ) as pool,
            ThreadPoolExecutor(self.concurrency, thread_name_prefix="job") as threads,
        ):
            helpers = [
                threading.Thread(target=self._keep_alive, args=(pool,), daemon=True),
                threading.Thread(target=self._listen, daemon=True),
            ]
            for helper in helpers:
                helper.start()
            log.info("worker %s started on %s", self.name, ", ".join(self.queues))
            try:
                self._loop(pool, threads, until_empty)
            finally:
                self._stop.set()
                threads.shutdown(wait=True)
                self._drained.set()
                for helper in helpers:
                    helper.join(timeout=5)
        log.info("worker %s stopped", self.name)

    def _loop(
        self, pool: ConnectionPool[Any], threads: ThreadPoolExecutor, until_empty: bool
    ) -> None:
        while not self._stop.is_set():
            self._wake.clear()
            with self._lock:
                busy = len(self._running)
            jobs: list[q.Job] = []
            if busy < self.concurrency:
                try:
                    with pool.connection() as conn:
                        jobs = q.claim(
                            conn, self.queues, self.name, self.lease, self.concurrency - busy
                        )
                except psycopg.OperationalError as error:
                    log.warning("database unavailable, trying again: %s", error)
            for job in jobs:
                with self._lock:
                    self._running[job.id] = job
                threads.submit(self._execute, pool, job)
            if not jobs:
                if until_empty and not busy:
                    return
                self._wake.wait(0.05 if until_empty else self.poll)

    def _execute(self, pool: ConnectionPool[Any], job: q.Job) -> None:
        try:
            try:
                result = self.tasks.run(job)
            except Exception as error:
                log.warning("job %s (%s) failed: %r", job.id, job.task, error)
                retry = not isinstance(error, Discard)
                with pool.connection() as conn:
                    owned = q.fail(conn, job, traceback.format_exc(), retry=retry)
            else:
                with pool.connection() as conn:
                    owned = q.complete(conn, job, result)
            if not owned:
                log.warning("job %s lost its lease, its outcome was not recorded", job.id)
        except Exception:
            log.exception("could not record job %s, its lease will expire", job.id)
        finally:
            with self._lock:
                self._running.pop(job.id, None)
            self._wake.set()

    def _keep_alive(self, pool: ConnectionPool[Any]) -> None:
        """Three chances to renew before a lease expires. Also recovers jobs of dead workers."""
        pause = self.lease.total_seconds() / 3
        while True:
            with self._lock:
                active = list(self._running.values())
            try:
                with pool.connection() as conn:
                    for job in active:
                        q.heartbeat(conn, job, self.lease)
                    if q.release_expired(conn) + q.run_schedules(conn):
                        self._wake.set()
            except psycopg.Error as error:
                log.warning("housekeeping failed, trying again: %s", error)
            if self._drained.wait(min(pause, 5.0)):
                return

    def _listen(self) -> None:
        """NOTIFY only shortens the wait. Polling still finds every job if a signal is lost."""
        while not self._stop.is_set():
            try:
                with psycopg.connect(self.dsn, autocommit=True) as conn:
                    conn.execute(f"LISTEN {q.CHANNEL}")
                    while not self._stop.is_set():
                        for note in conn.notifies(timeout=0.5):
                            if note.payload in self.queues:
                                self._wake.set()
            except psycopg.Error:
                self._stop.wait(1.0)
