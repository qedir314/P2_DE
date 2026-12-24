# Road traffic streaming pipeline

**Gadir Rahmatov** · Student ID **M2026200722**

A streaming pipeline with Python, Apache Kafka and PostgreSQL. A producer replays one hour of real
road traffic into Kafka, with late and broken messages mixed in on purpose. A consumer checks every
message, counts the vehicles and averages their speed per station in 120-second windows, and stores
the results in PostgreSQL. Killing the consumer at any moment does not change the results.

```mermaid
flowchart LR
    file[Road data] --> producer
    producer -->|replay.jsonl| kafka[(Kafka<br>3 partitions)]
    kafka --> consumer
    consumer --> results[(window_results)]
    consumer --> late[(late_events)]
    consumer --> dead[(dead_letters)]
    producer -->|replay.jsonl| verify[verify, with Pandas]
    results --> verify
    late --> verify
    dead --> verify
```

The [design document](docs/design.md) explains the decisions and contains the measurements.

## Run it

You need Docker with Compose, and nothing else. No password or `.env` file has to be prepared.

```bash
git clone https://github.com/qedir314/P2_DE.git
cd P2_DE
docker compose up -d
```

The first start downloads and builds the images. After that the producer sends one hour of traffic in
about one minute.

**Check the results** with a separate Pandas script. It waits until the consumer has caught up, and
ends with `0 differences`:

```bash
docker compose run --rm verify --wait 120
```

**Look at the results:**

```bash
docker compose exec postgres psql -U traffic -d traffic -c "SELECT * FROM window_results ORDER BY window_start, entity_id LIMIT 3"
```

```text
      window_start      | entity_id |       window_end       | event_count | sum_speed | avg_speed
------------------------+-----------+------------------------+-------------+-----------+-----------
 2026-12-16 14:00:00+00 | tms-101   | 2026-12-16 14:02:00+00 |         184 |     14043 |   76.3207
 2026-12-16 14:00:00+00 | tms-102   | 2026-12-16 14:02:00+00 |          93 |      7666 |   82.4301
 2026-12-16 14:00:00+00 | tms-103   | 2026-12-16 14:02:00+00 |          80 |      7055 |   88.1875
```

**Follow the consumer**, which logs one line for each batch:

```bash
docker compose logs -f consumer
```

**See the state of the services** with `docker compose ps -a`. PostgreSQL, Kafka and the consumer
keep running and should be `healthy`. The producer is `healthy` while Kafka confirms its messages.
After about a minute it has sent everything and shows `Exited (0)`, like `db-password` and `init`.
That is correct. Those two have no healthcheck: they only run for a moment at the start, and the next
services wait until they have succeeded.

**Start over.** This removes all containers and data:

```bash
docker compose down -v
```

`docker compose up -d` can be repeated without starting over. The producer then sends the same
messages again. The windows and the late events stay the same, and only the broken messages are added
to `dead_letters` once more. After a change to the code, add `--build`.

## Event source

The events are real: each one is a vehicle passing a road sensor in Finland. The extract in
[`data/`](data/README.md) has 81,924 of them, from 20 stations on 16 December 2026, 16:00 to 17:00
Finnish time.

Source: Fintraffic / [digitraffic.fi](https://www.digitraffic.fi/en/road-traffic/lam/), licence
[CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). I kept one hour, removed the rows that the
sensors had marked as faulty, and added row numbers.

| Field | Example | Meaning |
| --- | --- | --- |
| `event_id` | `5b6086ce-...` | unique ID, always the same for the same passing: a UUID made from station, date and row number |
| `event_time` | `2026-12-16T14:00:00.760Z` | when the vehicle passed, in UTC |
| `entity_id` | `tms-101` | the station |
| `speed_kmh` | `65` | the speed of the vehicle |

The producer saves two files before it sends anything. `events.jsonl` holds the clean events, and
`replay.jsonl` holds the exact messages in the order they are sent. To copy the second one out of the
container:

```bash
docker compose cp producer:/data/replay.jsonl .
```

**Faults on purpose.** With the default settings, 8% of the events are sent late, about a quarter of
those so late that their window has closed, and 2% are malformed. The same seed always gives the same file,
byte for byte.

## Settings

To change a setting, write it into a file called `.env` next to `compose.yaml`, for example
`SPEED=240`.

| Setting | Default | Meaning |
| --- | --- | --- |
| `STUDENT_ID` | `M2026200722` | decides the window size and the allowed lateness |
| `SEED` | `42` | which events become late or malformed |
| `SPEED` | `60` | 60 sends one hour per minute, 0 sends without waiting |
| `LATE_SHARE` | `0.08` | share of late events |
| `EXPIRED_SHARE` | `0.25` | share of the late events that arrive after their window has closed |
| `MALFORMED_SHARE` | `0.02` | share of malformed events |
| `BATCH_SIZE` | `500` | most messages in one transaction |

After changing `STUDENT_ID`, `SEED` or a share, start over with `docker compose down -v`. Otherwise
the database mixes two different streams, and `verify` reports it.

## Windows and lateness

The student ID decides both values. The letter does not count: 2026200722 = 3 × 675,400,240 + 2, so
the remainder is **2**.

| Student ID mod 3 | Window size | Allowed lateness |
| --- | --- | --- |
| 0 | 30 s | 10 s |
| 1 | 60 s | 30 s |
| **2** | **120 s** | **60 s** |

- Windows are tumbling and per station. A window includes its start and excludes its end.
- Each station has a watermark: its newest event time minus 60 s. A window is closed once its end is
  at or before the watermark.
- A late event whose window is still open is counted in that window. If the window has closed, the
  event goes to `late_events`, and the result does not change.

Example: the window from 14:00:00 to 14:02:00 closes when the station sends an event from 14:03:00 or
later. Only event times count, never the clock.

## Validation rules

The consumer checks every message. The first rule that fails sends it to `dead_letters`, with the
reason and the original bytes.

| Reason | The message is rejected if |
| --- | --- |
| `no_timestamp` | Kafka has no usable sending time for it |
| `empty_payload` | it has no body |
| `invalid_json` | it is not UTF-8 or not valid JSON; `NaN` and `Infinity` are not valid either |
| `not_an_object` | the JSON is something else than an object, such as a list |
| `missing_field` | one of the four fields is missing |
| `invalid_event_id` | the ID is not a UUID |
| `invalid_entity_id` | the station is not `tms-` followed by 1 to 10 digits |
| `invalid_event_time` | the time is not ISO 8601 with a time zone, or is before 1970 |
| `future_event_time` | the event is more than 5 minutes newer than the sending time |
| `invalid_speed` | the speed is not a number, or has more than 3 decimal places |
| `speed_out_of_range` | the speed is below 0 or above 250 km/h |

The code is in [`core/validation.py`](src/traffic_pipeline/core/validation.py).

## Tables

The definitions are in [`migrations/001_tables.sql`](migrations/001_tables.sql). All times are
`timestamptz` and all speeds `numeric`, so nothing is rounded by accident.

**`window_results`**: one row for each window and station. Primary key: `window_start`, `entity_id`.

| Column | Type | Meaning |
| --- | --- | --- |
| `window_start`, `window_end` | `timestamptz` | the window |
| `entity_id` | `text` | the station |
| `event_count` | `integer` | number of vehicles |
| `sum_speed` | `numeric` | exact sum of their speeds, needed to continue the average |
| `avg_speed` | `numeric` | average speed, rounded to 4 places |

**`late_events`**: events that arrived after their window had closed. Primary key: `event_id`.

| Column | Type | Meaning |
| --- | --- | --- |
| `event_id` | `uuid` | the event |
| `entity_id`, `event_time`, `speed_kmh` | `text`, `timestamptz`, `numeric` | its other fields |
| `window_start` | `timestamptz` | the closed window it belongs to |
| `newest_event_time` | `timestamptz` | the station's newest event time when it arrived |
| `kafka_partition`, `kafka_offset` | `integer`, `bigint` | where it was in Kafka |

**`dead_letters`**: messages that failed validation. Primary key: `topic`, `kafka_partition`,
`kafka_offset`.

| Column | Type | Meaning |
| --- | --- | --- |
| `topic`, `kafka_partition`, `kafka_offset` | `text`, `integer`, `bigint` | where it was in Kafka |
| `payload` | `bytea` | the original bytes |
| `reason`, `detail` | `text` | the rule that failed, and what was found |
| `sent_at` | `timestamptz` | when it was sent |

**What the consumer needs to continue after a restart:**

| Table | Columns | Meaning |
| --- | --- | --- |
| `processed_events` | `event_id uuid` (primary key) | every event that was counted or set aside as late |
| `entity_watermarks` | `entity_id text` (primary key), `newest_event_time timestamptz` | the newest event time of each station |

## Delivery approach

**Kafka delivers each message at least once, and each event changes the results exactly once.**

1. The consumer reads a batch and saves everything about it in one PostgreSQL transaction: totals,
   late events, dead letters, watermarks and the IDs of the events.
2. Only then does it commit the offsets to Kafka.

If the consumer dies in between, Kafka sends the batch again. The IDs are already in
`processed_events`, so the consumer skips those events. An upsert alone would not be enough: it
protects against writing a row twice, but not against adding an event to a count twice.
[The design document](docs/design.md#2-what-happens-if-the-consumer-is-killed-after-the-database-write-but-before-the-offset-commit)
names the lines that do this.

## Recovery tests

Each script interrupts the pipeline and compares checksums of `window_results` and `late_events` with
a run that was not interrupted. All of them give the same checksums, and `verify` reports
`0 differences` after each.

| Script in `scripts/demo/` | What it does | Result on 23 December 2026 |
| --- | --- | --- |
| `kill_consumer.sh` | kills the consumer three times (SIGKILL) | killed with 13,713, 23,028 and 38,736 of 80,285 events saved; same results |
| `crash_before_offset_commit.sh` | crashes it three times between the database and the offset commit | Kafka sent those batches again, all their events were skipped; same results |
| `malformed_burst.sh` | sends 1,000 malformed messages during a replay | 1,000 more dead letters, the consumer never stopped; same results |
| `replay_twice.sh` | kills the producer halfway, then runs it twice more | same results both times |
| `restart_postgres.sh` | restarts PostgreSQL during a replay | the consumer lost its connection and stopped, and Docker started it again; same results |

To repeat one, for example:

```bash
bash scripts/demo/kill_consumer.sh
```

A script takes 1 to 2 minutes and needs Bash, on Windows for example Git Bash. It uses its own
containers and volumes, so it does not touch the pipeline started above. With other settings, run
`scripts/demo/baseline.sh` first.

## Throughput

One consumer saves about **30,000 messages per second** (median of 5 runs, on a laptop with other
programs running). The limit is the consumer, which does everything one step after another.
[How it was measured, and why](docs/design.md#measurements).

## Development

You need Python 3.12 or newer. On Windows:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
```

On Linux or macOS:

```bash
python3 -m venv .venv
source .venv/bin/activate
```

Then, on any system:

```bash
pip install -e ".[dev]"
pre-commit install
pytest tests/unit
```

The unit tests need neither Kafka nor a database. The tests in `tests/integration` need a PostgreSQL
to work in, and are skipped without one:

```bash
docker run -d --rm --name test-db -e POSTGRES_HOST_AUTH_METHOD=trust -p 127.0.0.1:55432:5432 postgres:16
```

Set `TEST_DATABASE_URL` to `postgresql://postgres@127.0.0.1:55432/postgres`, run
`pytest tests/integration`, and stop the database with `docker stop test-db`.

GitHub Actions runs the linter, both groups of tests and a build of the image on every pull request.

| Folder | Content |
| --- | --- |
| `src/traffic_pipeline/core/` | validation, windowing and lateness, without Kafka or database code |
| `src/traffic_pipeline/producer/` | reads the road data, adds faults, sends the replay |
| `src/traffic_pipeline/consumer/` | reads batches and commits offsets |
| `src/traffic_pipeline/db/` | connection, migrations and the transaction for a batch |
| `scripts/` | the Pandas check, the recovery tests, the benchmark and the data download |
| `migrations/` | the table definitions |
