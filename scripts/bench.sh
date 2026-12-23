#!/usr/bin/env bash
# Measure how many messages per second the consumer saves, and what limits it.
#
# Needs the six-hour file: python scripts/fetch_data.py --hours 12 18
# Takes about 6 minutes. Run it with nothing else going on. For a quick look: RUNS=1
source "$(dirname "$0")/demo/lib.sh"

SOURCE=data/tms_2026-12-16_12-18.csv.gz
RUNS=${RUNS:-3}
SETUPS="100:1 500:1 2000:1 500:3" # batch size:number of consumers

consumer_log() { docker compose logs --no-log-prefix "$@" consumer; }

cpu_seconds() {
  docker compose exec -T "$1" awk '/^usage_usec/ { print $2 / 1e6 }' /sys/fs/cgroup/cpu.stat
}

# Forget everything the consumers have done. The messages stay in Kafka.
forget_results() {
  docker compose rm -sf consumer >/dev/null 2>&1
  sql "SET client_min_messages = warning; DROP SCHEMA public CASCADE; CREATE SCHEMA public"
  docker compose run --rm init >/dev/null
  docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 --group traffic-consumer --topic road-traffic \
    --reset-offsets --to-earliest --execute >/dev/null
  sql "CHECKPOINT" # so that no run has to write what the last one left behind
}

# Read from the log, because asking Kafka or PostgreSQL would slow down what is measured.
every_message_is_logged() {
  consumer_log | awk -v all="$messages" '/^batch:/ { n += $2 } END { exit n < all }'
}

consume_everything() { # $1: batch size, $2: number of consumers
  BATCH_SIZE=$1 docker compose up -d --no-deps --scale consumer="$2" consumer
  wait_for 600 every_message_is_logged
}

# One line for a run. For each kind of work: milliseconds per batch, and its share of the
# consumers' time.
#
# The time runs from the first message to the last offset commit, by the timestamps of the
# log. A batch is logged when it is done, so it began as long before as its work took. An
# incomplete batch is left out: there the consumer waited a second for messages that never
# came.
summary() {
  consumer_log -t | awk -v size="$1" -v consumers="$2" '
    $2 == "batch:" && $3 == size {
      split($1, clock, /[T:Z]/)
      end = clock[2] * 3600 + clock[3] * 60 + clock[4]
      begin = end - ($17 + $20 + $23) / 1000 # python, database and offsets
      if (!batches || begin < first) { first = begin; waited = $14 }
      if (end > last) last = end
      batches++
      for (i = 13; i < NF; i += 3) ms[$i] += $(i + 1)
    }
    END {
      ms["poll"] -= waited # for the very first message
      seconds = last - first
      printf "%5d %9d %8.0f %8.1f", size, consumers, batches * size / seconds, seconds
      total = seconds * 1000 * consumers
      ms["other"] = total - ms["poll"] - ms["python"] - ms["database"] - ms["offsets"]
      split("poll python database offsets other", kinds, " ")
      for (i = 1; i <= 5; i++) {
        printf " %6.2f %3.0f%%", ms[kinds[i]] / batches, 100 * ms[kinds[i]] / total
      }
      print ""
    }'
}

check_same_results() {
  wait_for 30 everything_is_read
  local found
  found=$(results)
  [ "$found" = "${expected:=$found}" ] || fail "this run gave other results:
$found
instead of:
$expected"
}

[ -f "$SOURCE" ] || fail "$SOURCE is missing: python scripts/fetch_data.py --hours 12 18"

say "Load six hours of traffic into Kafka"
start_over
messages=$(docker compose run --rm -e SPEED=0 -e SOURCE_FILE="$SOURCE" -v ./data:/app/data:ro \
  producer | awk '/^delivered/ { print $2 }')
echo "$messages messages"

header=" size consumers   msgs/s  seconds"
header+="        poll      python    database     offsets       other"
say "Every setup $RUNS time(s): ms per batch and share of the time"
echo "$header"
lines="" expected=""
for _ in $(seq "$RUNS"); do
  for setup in $SETUPS; do # in turn, so that a machine slowing down affects all of them
    forget_results
    consume_everything "${setup%:*}" "${setup#*:}"
    line=$(summary "${setup%:*}" "${setup#*:}")
    echo "$line"
    lines+="$line"$'\n'
    check_same_results
  done
done

say "The median run of each setup"
echo "$header"
printf '%s' "$lines" | sort -k2,2n -k1,1n -k3,3n |
  awk -v runs="$RUNS" 'NR % runs == int((runs + 1) / 2) % runs'

say "One more run, batch size 500: what PostgreSQL itself is busy with, in seconds"
sql "ALTER SYSTEM SET shared_preload_libraries = 'pg_stat_statements'"
sql "ALTER SYSTEM SET track_wal_io_timing = on"
docker compose restart postgres
wait_for 30 sql "SELECT 'PostgreSQL is back'"
forget_results
sql "CREATE EXTENSION pg_stat_statements; SELECT FROM pg_stat_reset_shared('wal')"
before=$(cpu_seconds postgres)
consume_everything 500 1
after=$(cpu_seconds postgres)
echo "$header"
summary 500 1
echo
sql "
  SELECT to_char(total_exec_time / 1000, '990.00'),
         left(regexp_replace(query, '\s+', ' ', 'g'), 70)
  FROM pg_stat_statements ORDER BY total_exec_time DESC LIMIT 5;
  SELECT to_char(sum(total_exec_time) / 1000, '990.00'), 'all statements'
  FROM pg_stat_statements;
  SELECT to_char(wal_sync_time / 1000, '990.00'), 'flushing commits to disk'
  FROM pg_stat_wal"
awk -v consumer="$(cpu_seconds consumer)" -v before="$before" -v after="$after" 'BEGIN {
  printf "%7.2f CPU time of the consumer\n%7.2f CPU time of PostgreSQL\n", consumer, after - before
}'
check_same_results

say "All runs gave the same results. Are they right?"
echo "$expected"
docker compose run --rm verify
