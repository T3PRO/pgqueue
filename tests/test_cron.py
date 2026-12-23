import random
from datetime import UTC, datetime, timedelta

import pytest

from pgqueue import Cron


def at(text: str) -> datetime:
    return datetime.fromisoformat(text).replace(tzinfo=UTC)


@pytest.mark.parametrize(
    ("cron", "now", "expected"),
    [
        ("* * * * *", "2026-01-01T10:00:30", "2026-01-01T10:01"),
        ("*/15 * * * *", "2026-01-01T10:15", "2026-01-01T10:30"),
        ("0 9 * * 1-5", "2026-01-02T09:00", "2026-01-05T09:00"),
        ("30 2 1 * *", "2026-01-31T00:00", "2026-02-01T02:30"),
        ("0 0 29 2 *", "2026-01-01T00:00", "2028-02-29T00:00"),
        ("0 0 * * 7", "2026-01-01T00:00", "2026-01-04T00:00"),
        ("0 0 13 * 5", "2026-01-01T00:00", "2026-01-02T00:00"),
        ("5,10 8-10/2 * 12 *", "2026-12-31T10:10", "2027-12-01T08:05"),
    ],
)
def test_next_run(cron: str, now: str, expected: str) -> None:
    assert Cron.parse(cron).after(at(now)) == at(expected)


def test_time_zone() -> None:
    assert Cron.parse("30 9 * * *").after(at("2026-01-01T00:00"), "Asia/Kolkata") == at(
        "2026-01-01T04:00"
    )


def test_hour_skipped_by_a_clock_change_does_not_run() -> None:
    found = Cron.parse("30 2 * * *").after(at("2026-03-28T12:00"), "Europe/Berlin")
    assert found == at("2026-03-30T00:30")


def test_hour_repeated_by_a_clock_change_runs_once() -> None:
    cron = Cron.parse("30 2 * * *")
    first = cron.after(at("2026-10-24T12:00"), "Europe/Berlin")
    assert first == at("2026-10-25T00:30")
    assert cron.after(first, "Europe/Berlin") == at("2026-10-26T01:30")


@pytest.mark.parametrize(
    "cron", ["", "* * * *", "60 * * * *", "* 24 * * *", "*/0 * * * *", "9-5 * * * *", "a * * * *"]
)
def test_bad_expressions(cron: str) -> None:
    with pytest.raises(ValueError):
        Cron.parse(cron)


def test_date_that_never_comes() -> None:
    with pytest.raises(ValueError, match="never"):
        Cron.parse("0 0 31 2 *").after(at("2026-01-01T00:00"))


def test_agrees_with_checking_every_minute() -> None:
    rng = random.Random(7)
    for _ in range(60):
        cron = Cron.parse(
            f"{rng.randrange(60)} {rng.choice(['*', '*/6', '3,17'])} "
            f"{rng.choice(['*', '10-12', '1'])} * {rng.choice(['*', '1-5', '0'])}"
        )
        start = at("2026-01-01T00:00") + timedelta(minutes=rng.randrange(500_000))
        slow = start + timedelta(minutes=1)
        while not (slow.minute in cron.minutes and slow.hour in cron.hours and cron._on_day(slow)):
            slow += timedelta(minutes=1)
        assert cron.after(start) == slow
