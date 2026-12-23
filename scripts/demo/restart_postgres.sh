#!/usr/bin/env bash
# Restart PostgreSQL while the consumer works through a replay. Nobody helps the consumer.
source "$(dirname "$0")/lib.sh"

say "A whole replay waits in Kafka"
load_backlog
start_consumer
wait_for_events 1

say "Restart PostgreSQL"
docker compose restart postgres

check_results
# It only notices in the middle of a batch, so this also shows that there was work left.
restarts=$(consumer_restarts)
[ "$restarts" -ge 1 ] || fail "the restart came too late, with nothing left to read"
echo "the consumer lost its connection and was started again $restarts time(s) by Docker"
