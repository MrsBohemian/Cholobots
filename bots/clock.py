# ABOUTME: Business-local calendar date for the bots (America/Chicago), independent of the host clock.
# ABOUTME: First piece of story #27's shared clock; only today() exists so far.
from datetime import date, datetime
from zoneinfo import ZoneInfo

LOCAL_TZ = ZoneInfo("America/Chicago")


def today(now: datetime | None = None) -> date:
    current = datetime.now(LOCAL_TZ) if now is None else now
    if current.tzinfo is None or current.utcoffset() is None:
        raise ValueError("clock.today() needs a timezone-aware datetime")
    return current.astimezone(LOCAL_TZ).date()
