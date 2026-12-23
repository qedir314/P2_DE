"""Splits the time a batch takes into kinds of work, to see what limits the throughput."""

import time
from collections import Counter


class Stopwatch:
    def __init__(self, clock=time.perf_counter):
        self._clock = clock
        self._last = clock()
        self._seconds = Counter()  # by kind of work

    def lap(self, work: str) -> None:
        """All the time since the last lap, or since the start, went into this kind of work."""
        now = self._clock()
        self._seconds[work] += now - self._last
        self._last = now

    def __str__(self) -> str:
        return ", ".join(f"{work} {s * 1000:.1f} ms" for work, s in self._seconds.items())
