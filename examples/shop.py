"""An order and its follow-up jobs, saved in one transaction.

export PGQUEUE_DSN=postgresql://postgres:dev@127.0.0.1:55432/pgqueue
python examples/shop.py
cd examples && pgqueue worker shop:tasks --until-empty
"""

import os
import random
import time

import psycopg

from pgqueue import Discard, Tasks, enqueue, migrate, schedule

tasks = Tasks()


@tasks.task("send_receipt")
def send_receipt(order: int, email: str) -> str:
    if "@" not in email:
        raise Discard(f"{email!r} is not an email address")
    time.sleep(random.uniform(0.01, 0.05))
    return f"receipt for order {order} sent"


@tasks.task("reserve_stock")
def reserve_stock(order: int) -> None:
    if random.random() < 0.2:
        raise ConnectionError("the warehouse did not answer")


@tasks.task("daily_report")
def daily_report() -> str:
    return "report written"


def place_order(conn: psycopg.Connection, email: str) -> int:
    with conn.transaction():
        (order,) = conn.execute(
            "INSERT INTO shop_order (email) VALUES (%s) RETURNING id", (email,)
        ).fetchone()
        enqueue(conn, "send_receipt", {"order": order, "email": email}, max_attempts=3)
        enqueue(conn, "reserve_stock", {"order": order}, priority=10)
    return order


if __name__ == "__main__":
    with psycopg.connect(os.environ["PGQUEUE_DSN"], autocommit=True) as conn:
        migrate(conn)
        conn.execute(
            "CREATE TABLE IF NOT EXISTS shop_order (id serial PRIMARY KEY, email text NOT NULL)"
        )
        for number in range(200):
            place_order(conn, "broken-address" if number % 50 == 0 else f"user{number}@example.com")
        schedule(conn, "daily-report", "0 7 * * 1-5", "daily_report", timezone="Asia/Kolkata")
    print("200 orders placed, 400 jobs waiting")
