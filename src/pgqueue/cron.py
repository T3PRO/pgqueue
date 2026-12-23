"""Five-field cron expressions with time zones."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

_FIELDS = (("minute", 0, 59), ("hour", 0, 23), ("day", 1, 31), ("month", 1, 12), ("weekday", 0, 7))
_HORIZON = timedelta(days=366 * 8)


def _values(field: str, name: str, low: int, high: int) -> frozenset[int]:
    found: set[int] = set()
    for part in field.split(","):
        span, slash, step_text = part.partition("/")
        try:
            step = int(step_text) if slash else 1
            if span == "*":
                first, last = low, high
            elif "-" in span:
                first, last = (int(v) for v in span.split("-"))
            else:
                first = int(span)
                last = high if slash else first
        except ValueError:
            raise ValueError(f"bad {name} field: {field!r}") from None
        if step < 1 or not low <= first <= last <= high:
            raise ValueError(f"bad {name} field: {field!r}, allowed values are {low}-{high}")
        found.update(range(first, last + 1, step))
    return frozenset(found)


@dataclass(frozen=True)
class Cron:
    minutes: frozenset[int]
    hours: frozenset[int]
    days: frozenset[int]
    months: frozenset[int]
    weekdays: frozenset[int]
    either_day: bool

    @classmethod
    def parse(cls, text: str) -> Cron:
        fields = text.split()
        if len(fields) != 5:
            raise ValueError(f"a cron expression has 5 fields, got {len(fields)}: {text!r}")
        minutes, hours, days, months, weekdays = (
            _values(field, *spec) for field, spec in zip(fields, _FIELDS, strict=True)
        )
        # Cron counts Sunday as 0 or 7. With both day fields set, either one may match.
        weekdays = frozenset(day % 7 for day in weekdays)
        both = not fields[2].startswith("*") and not fields[4].startswith("*")
        return cls(minutes, hours, days, months, weekdays, both)

    def _on_day(self, moment: datetime) -> bool:
        by_date = moment.day in self.days
        by_weekday = moment.isoweekday() % 7 in self.weekdays
        return (by_date or by_weekday) if self.either_day else (by_date and by_weekday)

    def after(self, moment: datetime, timezone: str = "UTC") -> datetime:
        """The first matching time strictly after `moment`, in UTC.

        Local times that a clock change skips do not run; times it repeats run once.
        """
        zone = ZoneInfo(timezone)
        local = moment.astimezone(zone).replace(second=0, microsecond=0, tzinfo=None)
        limit = local + _HORIZON
        local += timedelta(minutes=1)
        while local < limit:
            if local.month not in self.months:
                local = (local.replace(day=1, hour=0, minute=0) + timedelta(days=32)).replace(day=1)
            elif not self._on_day(local):
                local = local.replace(hour=0, minute=0) + timedelta(days=1)
            elif local.hour not in self.hours:
                local = local.replace(minute=0) + timedelta(hours=1)
            elif local.minute not in self.minutes:
                local += timedelta(minutes=1)
            else:
                result = local.replace(tzinfo=zone).astimezone(UTC)
                exists = result.astimezone(zone).replace(tzinfo=None) == local
                if exists and result > moment:
                    return result
                local += timedelta(minutes=1)
        raise ValueError("this cron expression never matches a date")
