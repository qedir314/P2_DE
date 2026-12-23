# Design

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
| 100 | 1 | 14,127 | 12,497 to 15,866 | 0% | 17% | 69% | 12% | 1% |
| **500** | **1** | **30,092** | 26,428 to 32,285 | 1% | 34% | 56% | 8% | 1% |
| 2000 | 1 | 40,831 | 31,613 to 48,536 | 2% | 48% | 47% | 3% | 0% |
| 500 | 3 | 55,857 | 46,126 to 58,016 | 9% | 21% | 34% | 4% | 33% |

### What limits it

**The database step is the largest part, and much of it is paid per batch.** It takes 4.9 ms for
100 messages, 9.3 ms for 500 and 23.1 ms for 2,000. That fits about 4 ms for each batch plus
0.01 ms for each message. With 500 messages, the fixed part is about 40% of the step. This is why
larger batches help.

**Larger batches only help up to a point.** Python takes about 0.012 ms per message at every batch
size. With 2,000 messages it already takes as long as the database step.

**PostgreSQL has room left.** Three consumers save 1.9 times as many messages per second as one,
and the database step takes about as long per batch (8.9 and 9.3 ms). A longer run would gain more.
In three extra runs, the second and third consumer began 3 s after the first, which matches Kafka's
default heartbeat: only then does the first one learn that others have joined. That is most of the
33% "other". The rest is the wait at the end for the largest partition, which holds 40% of the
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

- **More consumers**, up to one per partition: at least 1.9 times as fast, without any change to
  the code. The results stay the same.
- **Larger batches:** 1.4 times as fast with 2,000 messages. After a crash, more messages are read
  again.
- **Fewer round trips** in a transaction would shrink the largest part of the database step. This
  has not been tried.

### Limits of this measurement

- Everything runs on one machine, so there is hardly any network delay. With a database elsewhere,
  the fixed cost of a batch would grow.
- A run saves 378,000 events. The table of processed IDs keeps growing in real use, and once it no
  longer fits in memory, looking up IDs would become slower.

### Repeat it

```bash
python scripts/fetch_data.py --hours 12 18   # once, about 17 MB from digitraffic.fi
RUNS=5 bash scripts/bench.sh                 # about 10 minutes
```
