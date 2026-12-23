#!/usr/bin/env bash
# Crash the consumer three times between its two commits: the batch is in the database, but
# Kafka does not know, so it sends the batch again.
source "$(dirname "$0")/lib.sh"

crashed_three_times() { [ "$(consumer_restarts)" -ge 3 ]; }
consumer_log() { docker compose logs --no-log-prefix consumer; }

say "A whole replay waits in Kafka"
load_backlog

say "The consumer exits after every 5th database commit, and Docker starts it again"
CRASH_AFTER_BATCHES=5 start_consumer
wait_for 90 crashed_three_times
consumer_log | grep -E '^CRASH|[1-9][0-9]* duplicates'
repeated=$(consumer_log | grep -cE '[1-9][0-9]* duplicates' || true)

say "Start it without the crashes, to read the rest"
start_consumer
check_results
[ "$repeated" -ge 2 ] || fail "no crash made Kafka send a batch again"
