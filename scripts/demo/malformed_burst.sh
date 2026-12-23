#!/usr/bin/env bash
# Send 1,000 malformed messages at once in the middle of a replay.
source "$(dirname "$0")/lib.sh"

say "A replay at 240 times real speed, about 15 s"
start_over
SPEED=240 docker compose up -d
producer=$(docker compose ps -aq producer)
wait_for_events 5000

say "The burst"
docker compose run --rm --no-deps producer burst --count 1000
[ "$(docker inspect -f '{{.State.Running}}' "$producer")" = true ] ||
  fail "the burst came too late, after the replay"
[ "$(docker wait "$producer")" = 0 ] || fail "the replay failed"

check_results 1000
[ "$(consumer_restarts)" -eq 0 ] || fail "the consumer did not survive the burst"
echo "the consumer never stopped"
