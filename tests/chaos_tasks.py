import os
import time

import psycopg

from pgqueue import Tasks

tasks = Tasks()


@tasks.task("record")
def record(number: int) -> None:
    time.sleep(0.02)
    with psycopg.connect(os.environ["PGQUEUE_DSN"], autocommit=True) as conn:
        conn.execute("INSERT INTO effect (number) VALUES (%s)", (number,))
