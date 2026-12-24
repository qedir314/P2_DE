# Design

This document answers the four design questions and reports the [measurements](#measurements). The
links to the code open the exact lines, in the version of 24 December 2026. The
[README](../README.md) describes the pipeline itself.

## 1. Why this partition count and message key, and what ordering does it guarantee?

**The key is the station ID, and there are 3 partitions.**

*Key.* Windows and watermarks are kept per station, so the events of one station have to stay in
order, and nothing else does. Kafka only keeps order inside a partition, and it always puts the same
key into the same partition. So the station is the natural key.

*Partitions.* Each partition can have one consumer, so 3 partitions allow up to 3 consumers. One
would leave no room to grow. Many more would not help: there are only 20 stations, and one consumer
already handles far more than the sensors send. The split is not even. The partitions hold 7, 8 and 5
stations.

*Guarantee.* The consumer reads the events of a station in the order in which they were sent. There
is no order between stations, and none is needed. This is the order of sending, not of event time:
the producer sends some events late on purpose, and the lateness rule deals with them.

Three things protect the order:

- The producer is idempotent, so a retry can't write a message twice or swap two messages.
- The producer never gives up on a message. If Kafka is down, it waits. By default it would drop a
  message after 5 minutes and go on with newer ones. The next run would then send the dropped message
  too late, after the newer ones.
- The topic is created with exactly 3 partitions, and automatic creation is turned off. Adding
  partitions later would move stations to other partitions and break their order.

**In the code:** the partition count in [topic.py, line 8][partitions], the key in
[replay.py, line 74][key], the idempotent producer in [replay.py, line 21][idempotent], the unlimited
waiting time in [replay.py, line 25][timeout], and automatic creation turned off in
[compose.yaml, line 79][autocreate].

## 2. What happens if the consumer is killed after the database write but before the offset commit?

**Kafka sends the batch again, the consumer recognises every event in it, and the results don't
change.**

Kafka still has the old offset, so after the restart the consumer gets the same batch once more. But
the IDs of these events are already in `processed_events`: they were saved in the same transaction as
the results. The consumer drops every event whose ID is known, so nothing is counted twice.

**The line that makes this safe is [store.py, line 61][skip]:**

```python
new = [event for event_id, (event, _) in arrived.items() if event_id not in known]
```

It works because of two other places:

- The IDs are saved in the same transaction as the results ([store.py, lines 55 to 79][transaction]).
  Either both are there or neither is.
- The offsets are committed only after that transaction ([loop.py, lines 60 to 63][order]). The other
  way round, a crash in between would lose the batch.

An upsert by window and station is not enough by itself, because a window is spread over many batches.
Suppose 6 of a window's 10 events are saved and the consumer dies. If it kept its counts in memory, it
would restart at 0, count the other 4 and overwrite the 6. If it added to the stored count instead, it
would add the 6 again when Kafka repeats them. So the consumer keeps nothing in memory between
batches. It continues from the stored total and skips the IDs it knows.

If the consumer is killed before the database commit, PostgreSQL rolls everything back, and the
repeated batch is processed as if it were new.

**Tested:** [`crash_before_offset_commit.sh`](../scripts/demo/crash_before_offset_commit.sh) stops the
consumer three times exactly between the two commits. The log shows a repeated batch with
`0 counted, 492 duplicates`, and the final tables have the same checksums as a run without a crash.

## 3. How does the pipeline decide that a window is closed, and what happens to an event after that?

**A window is closed once its end is at or before the station's watermark. The watermark is the
newest event time of that station minus the allowed lateness of 60 s.**

For example, the window from 14:00:00 to 14:02:00 closes when the station sends an event from
14:03:00 or later. Only event times count, never the clock, so every run decides the same.

| An event for that window arrives | What happens |
| --- | --- |
| before the station has sent one from 14:03:00 or later | it is counted in the window, even if it is late |
| after that | it goes to `late_events`, and the result does not change |

`late_events` keeps the whole event, the window it belongs to, and the station's newest event time at
that moment. So it is possible to see later why it was too late.

Each station has its own watermark because Kafka keeps no order between partitions. With one
watermark for all, a fast partition could close the windows of a slow one, and the result would
depend on which partition was read first.

The rule has two costs:

- If a station goes silent, its last window never closes. The row is still correct, because results
  are written after every batch and not only when a window closes.
- One event with a wrong, later date closes the windows of its station too early. Validation rejects
  a date only if it is more than 5 minutes after the sending time. In a replay the messages are sent
  days after the events, so a date that is wrong by one day is accepted. I tried it with the default
  replay: when the middle event of station `tms-101` was dated a day too late, all 2,859 events after
  it went to `late_events`. They are not lost, and other stations are not affected. A limit on how
  far a single event may move the watermark would prevent it.

**In the code:** the rule in [windowing.py, line 33][closed], the decision for each event in
[windowing.py, lines 50 to 60][fold], and saving late events in [store.py, lines 157 to 166][late].

## 4. What delivery guarantee does the pipeline provide, and how would I strengthen it?

**Kafka delivers each message at least once, and each event changes the results exactly once.**

- *At least once*, because offsets are committed by hand and only after the database
  ([loop.py, line 34][manual] and [line 63][commit]).
- *Exactly once in the results*, because known IDs are skipped
  ([the table][ids] and [the line that fills it][saveids]). This also covers a producer that runs
  twice, which transactions in Kafka alone would not.

The guarantee has limits:

- **It covers the tables in PostgreSQL.** Another system fed by the consumer could see an event twice.
- **Dead letters are different.** A broken message may have no readable ID, so it is identified by its
  place in Kafka. Reading it again changes nothing, but replaying the file adds new rows.

What I would change, most important first:

| Weak point | Improvement |
| --- | --- |
| There is one Kafka broker, with one copy of each message ([topic.py, line 13][replicas]). If its disk fails, messages are lost. | Three brokers, 3 copies and `min.insync.replicas=2`. The producer already waits for every copy that is up to date (`acks=all`). |
| Kafka deletes messages after 7 days by default. A consumer that is down for longer would miss them. | Keep messages longer, and raise an alarm when the consumer falls behind. |
| There is one PostgreSQL server, and it holds all results and all state. | A replica and regular backups. |
| `processed_events` grows forever. | Delete IDs that are older than Kafka keeps its messages. A duplicate from a much later replay would then no longer be recognised. |

## Measurements

**One consumer saves about 30,000 messages per second** with the default batch size of 500: the
median of 5 runs, which ranged from 26,400 to 32,300. The real sensors send about 18 per second.

**The limit is the consumer itself.** It is one process that does everything in turn, and most of
its time goes into the database step. PostgreSQL is not the limit, and neither is Kafka.

### Method

[`scripts/bench.sh`](../scripts/bench.sh) measures the consumer alone:

1. It loads six hours of traffic, 393,560 messages, into Kafka while no consumer is running.
2. It starts the consumer and waits until every message is saved. The time runs from the first
   message to the last offset commit.
3. It empties the database, sets the offsets back to the start and goes on with the next setup.
   The setups take turns, so a machine that slows down affects all of them.

The consumer times each batch in four parts, and logs them:

| Part | What it covers |
| --- | --- |
| poll | getting the batch from the Kafka client |
| python | validation, windowing and the lateness rule |
| database | the whole transaction, from the first statement to the commit |
| offsets | committing the offsets to Kafka |

The total comes from the timestamps of the log, not from these timers. With one consumer the four
parts explain at least 98% of it, so no important cost is missing.

The last batch is never full, and the consumer waits a second for messages that don't come. That
batch is left out.

All 21 runs gave the same checksums, and the Pandas check found 0 differences.

**Machine:** a laptop with an Intel Core i7-14650HX (16 cores, 24 threads), 32 GB of memory and
SSDs, on Windows 11. Docker Desktop had all 24 threads and 15.4 GiB, with no limits per container.
Kafka, PostgreSQL and the consumer shared it. Other programs were running too, mainly the virus
scanner, which explains the spread between runs. The shares of the time hardly changed from run to
run.

### Results

Median of 5 runs on 23 December 2026. The full output is in [`bench.txt`](bench.txt).

| Batch size | Consumers | Messages per second | Lowest to highest | poll | python | database | offsets | other |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 100 | 1 | 14,127 | 12,497 to 15,866 | 1% | 17% | 69% | 12% | 1% |
| **500** | **1** | **30,092** | 26,428 to 32,285 | 1% | 34% | 56% | 8% | 1% |
| 2000 | 1 | 40,831 | 31,613 to 48,536 | 2% | 48% | 47% | 3% | 0% |
| 500 | 3 | 55,857 | 46,126 to 58,016 | 9% | 21% | 34% | 4% | 32% |

### What limits it

**The database step is the largest part, and much of it is paid per batch.** It takes 4.9 ms for
100 messages, 9.3 ms for 500 and 23.1 ms for 2,000. That fits about 4 ms for each batch plus
0.01 ms for each message. With 500 messages, the fixed part is about 40% of the step. This is why
larger batches help.

**Larger batches only help up to a point.** Python takes about 0.012 ms per message at every batch
size. With 2,000 messages it already takes as long as the database step.

**PostgreSQL has room left.** Three consumers save 1.9 times as many messages per second as one,
and the database step takes about as long per batch (9.1 and 9.3 ms). A longer run would gain more.
In three extra runs, the second and third consumer began 3 s after the first, which matches Kafka's
default heartbeat: only then does the first one learn that others have joined. That is most of the
32% "other". The rest is the wait at the end for the largest partition, which holds 40% of the
messages.

**The table of processed IDs is not the bottleneck.** I expected it to be, because every event adds
a row. One more run with PostgreSQL's own statistics shows where the 7.6 s of the database step went:

| Part of the database step | Seconds | Share |
| --- | --- | --- |
| Running all statements | 2.15 | 28% |
| ... of which looking up and adding processed IDs | 1.58 | 21% |
| Flushing commits to disk | 0.85 | 11% |
| The rest: converting values in the client, and waiting for each reply | 4.6 | 60% |

The IDs are the most expensive statements, but only 12% of the whole run of 13.3 s. In that run the
consumer used 9.1 s of CPU time and PostgreSQL 4.0 s.

### How to make it faster

- **More consumers**, up to one per partition: about 1.9 times as fast with three, without any
  change to the code. The results stay the same.
- **Larger batches:** 1.4 times as fast with 2,000 messages. After a crash, more messages are read
  again.
- **Fewer round trips** in a transaction would shrink the largest part of the database step. This
  has not been tried.

### Limits of this measurement

- Everything runs on one machine, so there is hardly any network delay. With a database elsewhere,
  the fixed cost of a batch would grow.
- A run saves 386,000 event IDs. The table of processed IDs keeps growing in real use, and once it no
  longer fits in memory, looking up IDs would become slower.

### Repeat it

```bash
python scripts/fetch_data.py --hours 12 18   # once, about 17 MB from digitraffic.fi
RUNS=5 bash scripts/bench.sh                 # about 10 minutes
```

[partitions]: https://github.com/qedir314/P2_DE/blob/76c83ef747e760b0f4a058f95ba7022505116515/src/traffic_pipeline/topic.py#L8
[key]: https://github.com/qedir314/P2_DE/blob/76c83ef747e760b0f4a058f95ba7022505116515/src/traffic_pipeline/producer/replay.py#L74
[idempotent]: https://github.com/qedir314/P2_DE/blob/76c83ef747e760b0f4a058f95ba7022505116515/src/traffic_pipeline/producer/replay.py#L21
[timeout]: https://github.com/qedir314/P2_DE/blob/76c83ef747e760b0f4a058f95ba7022505116515/src/traffic_pipeline/producer/replay.py#L25
[autocreate]: https://github.com/qedir314/P2_DE/blob/76c83ef747e760b0f4a058f95ba7022505116515/compose.yaml#L79
[skip]: https://github.com/qedir314/P2_DE/blob/76c83ef747e760b0f4a058f95ba7022505116515/src/traffic_pipeline/db/store.py#L61
[transaction]: https://github.com/qedir314/P2_DE/blob/76c83ef747e760b0f4a058f95ba7022505116515/src/traffic_pipeline/db/store.py#L55-L79
[order]: https://github.com/qedir314/P2_DE/blob/76c83ef747e760b0f4a058f95ba7022505116515/src/traffic_pipeline/consumer/loop.py#L60-L63
[closed]: https://github.com/qedir314/P2_DE/blob/76c83ef747e760b0f4a058f95ba7022505116515/src/traffic_pipeline/core/windowing.py#L33
[fold]: https://github.com/qedir314/P2_DE/blob/76c83ef747e760b0f4a058f95ba7022505116515/src/traffic_pipeline/core/windowing.py#L50-L60
[late]: https://github.com/qedir314/P2_DE/blob/76c83ef747e760b0f4a058f95ba7022505116515/src/traffic_pipeline/db/store.py#L157-L166
[manual]: https://github.com/qedir314/P2_DE/blob/76c83ef747e760b0f4a058f95ba7022505116515/src/traffic_pipeline/consumer/loop.py#L34
[commit]: https://github.com/qedir314/P2_DE/blob/76c83ef747e760b0f4a058f95ba7022505116515/src/traffic_pipeline/consumer/loop.py#L63
[ids]: https://github.com/qedir314/P2_DE/blob/76c83ef747e760b0f4a058f95ba7022505116515/migrations/001_tables.sql#L41-L44
[saveids]: https://github.com/qedir314/P2_DE/blob/76c83ef747e760b0f4a058f95ba7022505116515/src/traffic_pipeline/db/store.py#L76-L79
[replicas]: https://github.com/qedir314/P2_DE/blob/76c83ef747e760b0f4a058f95ba7022505116515/src/traffic_pipeline/topic.py#L13
