"""Data types shared across the pipeline."""

from datetime import datetime, timedelta
from decimal import Decimal
from typing import NamedTuple
from uuid import UUID


class WindowSettings(NamedTuple):
    size: timedelta
    lateness: timedelta


class Event(NamedTuple):
    event_id: UUID
    entity_id: str
    event_time: datetime  # UTC
    speed_kmh: Decimal


class Rejection(NamedTuple):
    reason: str  # a code such as "invalid_json"
    detail: str
