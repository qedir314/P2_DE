"""Download one hour of raw road sensor data and write the extract in data/.

Run once, from the repository root: python scripts/fetch_data.py
Source: Fintraffic / digitraffic.fi, licence CC BY 4.0.
"""

import gzip
import urllib.request
from collections.abc import Iterable, Iterator
from pathlib import Path

# 20 busy stations, 16 December 2026 (day 350), 16:00 to 17:00 Finnish time.
STATIONS = (101, 102, 103, 104, 106, 107, 108, 109, 110, 112)
STATIONS += (116, 117, 118, 119, 126, 128, 131, 137, 139, 140)
YEAR, DAY, HOUR = 26, 350, 16
URL = "https://tie.digitraffic.fi/api/tms/v1/history/raw/lamraw_{station}_{year}_{day}.csv"
OUTPUT = Path(__file__).resolve().parents[1] / "data" / "tms_2026-12-16_16.csv.gz"


def extract(lines: Iterable[str], hour: int) -> Iterator[str]:
    """The rows of one hour that the sensor did not mark faulty, each with its row number."""
    for number, line in enumerate(lines, start=1):
        row = line.rstrip("\r\n")
        fields = row.split(";")
        # Column 4 is the hour and column 13 is the faulty flag (0 means valid).
        if int(fields[3]) == hour and fields[12] == "0":
            yield f"{row};{number}"


def download(station: int) -> str:
    request = urllib.request.Request(
        URL.format(station=station, year=YEAR, day=DAY), headers={"Accept-Encoding": "gzip"}
    )
    with urllib.request.urlopen(request, timeout=60) as response:
        body = response.read()
        if response.headers.get("Content-Encoding") == "gzip":
            body = gzip.decompress(body)
    return body.decode("ascii")


def write_extract(path: Path, rows: Iterable[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    # mtime=0 and no file name in the header keep the bytes the same on every run.
    with path.open("wb") as file, gzip.GzipFile("", "wb", fileobj=file, mtime=0) as archive:
        archive.write("".join(f"{row}\n" for row in rows).encode("ascii"))


def main() -> None:
    rows: list[str] = []
    for station in STATIONS:
        kept = list(extract(download(station).splitlines(), HOUR))
        print(f"station {station}: {len(kept)} events")
        rows += kept
    write_extract(OUTPUT, rows)
    print(f"wrote {len(rows)} events to {OUTPUT}")


if __name__ == "__main__":
    main()
