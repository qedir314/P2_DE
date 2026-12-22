"""Makes the clean stream messy on purpose: late events and malformed messages.

The same events, window settings and seed always give the same messages in the same order.
"""

import json
import math
import random
from collections.abc import Sequence
from datetime import datetime

from traffic_pipeline.core.models import WindowSettings
from traffic_pipeline.core.windowing import is_closed, window_start
from traffic_pipeline.producer.replay_file import ReplayLine
from traffic_pipeline.producer.source import SourceEvent

# Long enough that the station has almost surely sent a newer event in the meantime.
MIN_DELAY_S = 4.0

MALFORMED_KINDS = (
    "cut_off_json",
    "invalid_utf8",
    "missing_field",
    "text_speed",
    "speed_999",
    "broken_time",
    "invalid_id",
    "year_2099",
)


class SharesTooLarge(ValueError):
    """The late and malformed shares ask for more events than there are."""


def to_message(event: SourceEvent) -> dict[str, object]:
    return {
        "event_id": str(event.event_id),
        "event_time": event.event_time.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "entity_id": event.entity_id,
        "speed_kmh": int(event.speed_kmh),  # the source only has whole km/h
    }


def inject_faults(
    events: Sequence[SourceEvent],  # sorted by event time
    seed: int,
    settings: WindowSettings,
    late_share: float,
    expired_share: float,
    malformed_share: float,
) -> list[ReplayLine]:
    """The messages in the order they are sent.

    A late event is sent some time after it happened: within the allowed lateness,
    or (for `expired_share` of the late ones) after its window has closed.
    """
    rng = random.Random(seed)
    late_count = _rounded_up(len(events), late_share)
    expired_count = _rounded_up(late_count, expired_share)
    malformed_count = _rounded_up(len(events), malformed_share)
    if late_count + malformed_count > len(events):
        raise SharesTooLarge("the late and malformed shares together ask for more than every event")

    # One sample, so no event is both late and malformed.
    chosen = rng.sample(range(len(events)), late_count + malformed_count)
    expired, within = chosen[:expired_count], chosen[expired_count:late_count]
    kinds = {
        index: MALFORMED_KINDS[n % len(MALFORMED_KINDS)]
        for n, index in enumerate(chosen[late_count:])
    }

    size, lateness = settings.size.total_seconds(), settings.lateness.total_seconds()
    too_long = (size + lateness + MIN_DELAY_S, 2 * (size + lateness))
    delays = {index: rng.uniform(MIN_DELAY_S, lateness) for index in within}
    delays |= {index: rng.uniform(*too_long) for index in expired}
    faults = dict.fromkeys(within, "late") | dict.fromkeys(expired, "expired")

    pending = []
    for index, event in enumerate(events):
        message = to_message(event)
        if index in kinds:
            value = _malform(message, kinds[index], rng)
            fault = f"malformed:{kinds[index]}"
        else:
            value = json.dumps(message)
            fault = faults.get(index)
        offset = (event.event_time - events[0].event_time).total_seconds()
        at_s = round(offset + delays.get(index, 0.0), 3)
        pending.append((at_s, index, event.entity_id, value, fault))
    pending.sort()  # by send time; the index keeps equal times in a fixed order

    return [
        ReplayLine(seq, at_s, key, value, fault)
        for seq, (at_s, _, key, value, fault) in enumerate(pending)
    ]


def malformed_burst(events: Sequence[SourceEvent], count: int, seed: int) -> list[ReplayLine]:
    """`count` broken messages to send at once. The kinds take turns, so all of them occur."""
    rng = random.Random(seed)
    lines = []
    for seq in range(count):
        event = events[seq % len(events)]
        kind = MALFORMED_KINDS[seq % len(MALFORMED_KINDS)]
        value = _malform(to_message(event), kind, rng)
        lines.append(ReplayLine(seq, 0.0, event.entity_id, value, f"malformed:{kind}"))
    return lines


def describe(lines: Sequence[ReplayLine], settings: WindowSettings) -> tuple[int, int, int]:
    """Count the late, the too late and the malformed messages, judged by their order."""
    newest: dict[str, datetime] = {}
    late = too_late = malformed = 0
    for line in lines:
        if (line.fault or "").startswith("malformed:"):
            malformed += 1
            continue
        happened = datetime.fromisoformat(json.loads(line.value)["event_time"])
        seen = newest.get(line.key, happened)
        if happened < seen:
            late += 1
            too_late += is_closed(window_start(happened, settings.size), seen, settings)
        newest[line.key] = max(seen, happened)
    return late, too_late, malformed


def _malform(message: dict[str, object], kind: str, rng: random.Random) -> str:
    broken = dict(message)
    match kind:
        case "missing_field":
            del broken[rng.choice(list(broken))]
        case "text_speed":
            broken["speed_kmh"] = "fast"
        case "speed_999":
            broken["speed_kmh"] = 999
        case "broken_time":
            broken["event_time"] = "16.12.2026 16:00"
        case "invalid_id":
            broken["event_id"] = "not-a-uuid"
        case "year_2099":
            broken["event_time"] = "2099" + str(broken["event_time"])[4:]
    text = json.dumps(broken)
    if kind == "cut_off_json":
        return text[: len(text) // 2]
    if kind == "invalid_utf8":
        # 0xFF never occurs in UTF-8. surrogateescape carries the raw byte inside a str.
        return (b"\xff" + text.encode()).decode("utf-8", "surrogateescape")
    return text


def _rounded_up(count: int, share: float) -> int:
    # Rounding to 6 places first drops float noise, so 7% of 100 is 7 and not 8.
    return math.ceil(round(count * share, 6))
