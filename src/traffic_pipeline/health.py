"""A heartbeat file for healthchecks.

A long-running service calls `beat` in its loop. `python -m traffic_pipeline.health` exits
with 0 while the last beat is recent, so a service that hangs shows up as unhealthy.
"""

import sys
import time
from pathlib import Path

HEARTBEAT = Path("/tmp/heartbeat")
MAX_AGE_S = 30


def beat(path: Path = HEARTBEAT) -> None:
    path.touch()


def is_alive(path: Path = HEARTBEAT) -> bool:
    try:
        return time.time() - path.stat().st_mtime <= MAX_AGE_S
    except FileNotFoundError:
        return False


def main() -> None:
    sys.exit(0 if is_alive(HEARTBEAT) else 1)


if __name__ == "__main__":
    main()
