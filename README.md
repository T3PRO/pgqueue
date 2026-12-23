# pgqueue

A background job queue that needs nothing but PostgreSQL. No broker, no extra server to run.

![Dashboard with queue sizes, finished jobs and dead jobs](docs/dashboard.png)

The main reason to keep jobs in the database is this:

```python
with conn.transaction():
    order = save_order(conn, cart)
    enqueue(conn, "send_receipt", {"order": order})
```

Either both are saved or neither is. With a separate broker, a crash between the two lines leaves an
order without a receipt, or a receipt for an order that does not exist.

## What it does

- Priorities, delayed jobs, and unique keys that stop duplicates while a job is active
- Retries with exponential backoff and jitter, then a dead state that you can inspect and retry
- Recurring jobs from cron expressions with time zones, run once even with many workers
- Leases: when a worker dies, its jobs go to another worker
- Clean shutdown: on SIGTERM a worker finishes its current jobs and takes no new ones
- A dashboard and a command line

## Does it lose jobs?

`tests/test_crash.py` runs 400 jobs and kills a worker with `SIGKILL` six times while it is working.
In the run recorded here, 24 jobs were interrupted, 0 were lost and 0 ran twice.

Running twice is still possible: a worker can finish the work and die before it records that. This
is **at-least-once** delivery, so make your tasks safe to repeat.

## Speed

| 3,000 empty jobs | No old jobs | 1,000,000 old jobs in the table |
|---|---|---|
| 1 connection | 541 jobs/s, claim p50 1.3 ms | 511 jobs/s, 1.4 ms |
| 4 connections | 1,639 jobs/s, 1.7 ms | 1,325 jobs/s, 2.2 ms |
| 8 connections | 1,940 jobs/s, 2.6 ms | 1,453 jobs/s, 3.8 ms |

The full worker with 8 threads ran 1,488 jobs/s. Measured with `benchmarks/throughput.py --jobs 3000`
on a 4-core laptop (i5-1145G7), with PostgreSQL 17 in Docker on the same machine and **its data in
memory**. With a real disk, each commit also waits for the disk, so expect lower numbers.

## Quick start

```bash
docker compose up -d
uv sync --all-extras
export PGQUEUE_DSN=postgresql://postgres:dev@127.0.0.1:55432/pgqueue

uv run python examples/shop.py          # 200 orders, 400 jobs
cd examples && uv run pgqueue worker shop:tasks --until-empty
uv run pgqueue dashboard                # http://127.0.0.1:8001
```

```python
from pgqueue import Discard, Tasks, enqueue, schedule

tasks = Tasks()

@tasks.task("send_receipt")
def send_receipt(order: int, email: str) -> None:
    if "@" not in email:
        raise Discard("not an address")      # a retry cannot fix this
    ...

enqueue(conn, "send_receipt", {"order": 7, "email": "a@example.com"}, priority=5)
schedule(conn, "nightly", "0 2 * * *", "cleanup", timezone="Asia/Kolkata")
```

## How it works

```mermaid
stateDiagram-v2
    [*] --> queued: enqueue
    queued --> running: claim (SKIP LOCKED, new lease token)
    running --> running: heartbeat extends the lease
    running --> done: complete (token must match)
    running --> queued: failed, or the lease ended
    running --> dead: no attempts left, or Discard
    dead --> queued: retry-dead
```

**Claiming.** `FOR UPDATE SKIP LOCKED` lets each worker take the next free row without waiting for
the others. A test has 8 connections drain 400 jobs and checks that no job was handed out twice.

**Leases and tokens.** A worker that hangs for a minute may wake up after its job was given to
someone else. Each claim creates a new token, and every later update must present it. The late
worker's update matches no row, so it cannot overwrite the new result.

**Indexes per state.** Finished jobs are not in the index that workers read. That is why a million
old rows add so little to the time of a claim.

**Waking up.** `NOTIFY` starts an idle worker at once. Polling stays on, because a notification is
lost when nobody is listening at that moment.

## When to use something else

- You need tens of thousands of jobs per second, or many consumers for one message: use a broker.
- Your jobs run for hours: a deploy will interrupt them, and they start again from the beginning.
- Tasks run on threads, so heavy Python computation needs several worker processes.
- A thread cannot be stopped from outside. A task that hangs forever keeps its slot, so set timeouts
  on your network calls.

## Development

```bash
docker compose up -d && uv sync --all-extras && uv run pytest
```

47 tests, `mypy --strict`. CI runs them on PostgreSQL 14, 17 and 18. MIT license.
