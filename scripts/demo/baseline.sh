#!/usr/bin/env bash
# One run without any interruption. Saves its checksums, which the other scripts compare with.
source "$(dirname "$0")/lib.sh"

say "One replay, no interruption"
load_backlog
start_consumer
wait_for 120 everything_is_read
docker compose run --rm verify

say "Saved in $BASELINE"
results | tee "$BASELINE"
