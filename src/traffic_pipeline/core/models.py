"""Data types shared across the pipeline."""

from datetime import timedelta
from typing import NamedTuple


class WindowSettings(NamedTuple):
    size: timedelta
    lateness: timedelta
