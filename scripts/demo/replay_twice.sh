#!/usr/bin/env bash
# Kill the producer halfway, run it again from the start, and then once more.
source "$(dirname "$0")/lib.sh"

say "A replay at 240 times real speed, killed halfway"
start_over
SPEED=240 docker compose up -d
wait_for_events 30000
docker compose kill -s SIGKILL producer
wait_for 120 everything_is_read
saved=$(events_saved)
echo "killed with $saved events saved"

for round in "Run it again from the start" "Run it once more"; do
  say "$round"
  # Broken messages have no ID to recognise them by, so each replay adds its own.
  before=$(dead_letters)
  docker compose run --rm --no-deps -e SPEED=0 producer
  check_results "$before"
done

total=$(events_saved)
[ "$saved" -lt "$total" ] || fail "the producer was killed too late, with nothing left to send"
