#!/usr/bin/env bash
# Kill the consumer three times while it works through a replay.
source "$(dirname "$0")/lib.sh"

say "A whole replay waits in Kafka"
load_backlog
start_consumer

say "Three times: SIGKILL, then start it again"
for events in 1 15000 30000; do
  wait_for_events "$events"
  docker compose kill -s SIGKILL consumer
  saved=$(events_saved)
  echo "killed with $saved events saved"
  docker compose start consumer # Docker does not restart what was killed by hand
done

check_results
total=$(events_saved)
[ "$saved" -lt "$total" ] || fail "the last kill came too late, with nothing left to read"
