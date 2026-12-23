"""Command line: migrate, worker, stats, retry-dead, purge, dashboard."""

from __future__ import annotations

import argparse
import importlib
import logging
import os
import signal
import sys
from collections.abc import Sequence
from datetime import timedelta

import psycopg

from . import queue as q
from .worker import Tasks, Worker


def load_tasks(spec: str) -> Tasks:
    module_name, _, attribute = spec.partition(":")
    sys.path.insert(0, os.getcwd())
    found = getattr(importlib.import_module(module_name), attribute or "tasks", None)
    if not isinstance(found, Tasks):
        raise ValueError(f"{spec} is not a pgqueue.Tasks object")
    return found


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="pgqueue", description=__doc__)
    parser.add_argument(
        "--dsn", default=os.environ.get("PGQUEUE_DSN", ""), help="default: $PGQUEUE_DSN"
    )
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("migrate", help="create the tables")
    worker = commands.add_parser("worker", help="run jobs")
    worker.add_argument("tasks", help="where the Tasks object is, for example myapp.jobs:tasks")
    worker.add_argument("--queues", default="default", help="comma separated")
    worker.add_argument("--concurrency", type=int, default=4)
    worker.add_argument("--lease", type=float, default=30, help="seconds")
    worker.add_argument("--until-empty", action="store_true", help="stop when nothing is ready")
    commands.add_parser("stats", help="show the size of each queue")
    retry = commands.add_parser("retry-dead", help="queue dead jobs again")
    retry.add_argument("ids", type=int, nargs="*", help="job ids, or nothing for all")
    clean = commands.add_parser("purge", help="delete finished jobs")
    clean.add_argument("--days", type=float, default=7)
    board = commands.add_parser("dashboard", help="start the web dashboard")
    board.add_argument("--port", type=int, default=8001)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        if args.command == "worker":
            worker = Worker(
                args.dsn,
                load_tasks(args.tasks),
                queues=args.queues.split(","),
                concurrency=args.concurrency,
                lease=timedelta(seconds=args.lease),
            )
            for number in (signal.SIGINT, signal.SIGTERM):
                signal.signal(number, lambda *_: worker.stop())
            worker.run(until_empty=args.until_empty)
            return 0
        if args.command == "dashboard":
            import uvicorn

            from .dashboard import create_app

            uvicorn.run(create_app(args.dsn), host="127.0.0.1", port=args.port)
            return 0
        with psycopg.connect(args.dsn, autocommit=True) as conn:
            if args.command == "migrate":
                q.migrate(conn)
                print("tables are ready")
            elif args.command == "stats":
                for row in q.stats(conn):
                    print("  ".join(f"{name}={value}" for name, value in row.items()))
            elif args.command == "retry-dead":
                print(f"{q.retry_dead(conn, args.ids or None)} jobs queued again")
            elif args.command == "purge":
                print(f"{q.purge(conn, timedelta(days=args.days))} jobs deleted")
        return 0
    except (psycopg.Error, ImportError, ValueError) as error:
        print(f"pgqueue: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
