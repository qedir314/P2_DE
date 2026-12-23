# Shared by the scripts in this folder, which show that no interruption changes the results.
# scripts/bench.sh uses it too.
#
# Each script runs in a Compose project of its own, named after the script. So it can start
# from nothing and remove everything without touching the stack of `docker compose up`.

set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

COMPOSE_PROJECT_NAME="traffic-demo-$(basename "$0" .sh)"
export COMPOSE_PROJECT_NAME
export COMPOSE_PROGRESS=quiet
export MSYS_NO_PATHCONV=1 # Git Bash on Windows would rewrite paths such as /opt/kafka
BASELINE=scripts/demo/baseline.txt

say() { printf '\n== %s\n' "$*"; }

fail() {
  echo "$*" >&2
  exit 1
}

clean_up() {
  if [ $? -eq 0 ]; then
    docker compose down -v
    say "PASSED: $(basename "$0")"
  else
    say "FAILED: $(basename "$0")"
    echo "The containers are kept for a look. To remove them:"
    echo "docker compose -p $COMPOSE_PROJECT_NAME down -v"
  fi
}
trap clean_up EXIT

# An empty stack: build the image and remove what an earlier run of the script has left.
start_over() {
  docker compose build
  docker compose down -v
}

# Put the whole replay into Kafka at once, with no consumer running yet. That leaves a
# backlog, so the consumer is busy when it is interrupted.
load_backlog() {
  start_over
  docker compose run --rm -e SPEED=0 producer
}

start_consumer() { docker compose up -d --no-deps consumer; }

sql() { docker compose exec -T postgres psql -U traffic -d traffic -qAt -F ' ' -c "$1"; }

events_saved() { sql "SELECT count(*) FROM processed_events"; }

dead_letters() { sql "SELECT count(*) FROM dead_letters"; }

consumer_restarts() { docker inspect -f '{{.RestartCount}}' "$(docker compose ps -aq consumer)"; }

# Repeat a command every second until it succeeds, for at most this many seconds.
wait_for() {
  local deadline=$((SECONDS + $1))
  shift
  until "$@"; do
    [ "$SECONDS" -lt "$deadline" ] || fail "gave up waiting for: $*"
    sleep 1
  done
}

# Wait until this many events are saved. The loop runs inside the container: the consumer
# needs only seconds for the whole replay, so starting psql from outside would be too slow.
wait_for_events() {
  docker compose exec -T postgres timeout 60 bash -c "
    until [ \$(psql -U traffic -d traffic -qAtc 'SELECT count(*) FROM processed_events') -ge $1 ]
    do sleep 0.1; done" || fail "gave up waiting for $1 events"
}

# Has the consumer committed its offset at the end of all 3 partitions? Column 6 is the lag.
everything_is_read() {
  docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 --describe --group traffic-consumer 2>/dev/null |
    awk '$2 == "road-traffic" && $6 == "0" { done++ } END { exit done != 3 }'
}

# Row count and checksum of each result table, in key order. The Kafka position of a late
# event stays out, because it changes when the messages are sent again. Dead letters are
# only counted: they are identified by that position.
results() {
  sql "
    SELECT 'window_results', count(*),
           md5(string_agg(w::text, ',' ORDER BY window_start, entity_id))
    FROM window_results w;
    SELECT 'late_events', count(*), md5(string_agg(l::text, ',' ORDER BY event_id))
    FROM (SELECT event_id, entity_id, event_time, speed_kmh, window_start, newest_event_time
          FROM late_events) l;
    SELECT 'dead_letters', count(*) FROM dead_letters"
}

# Compare the results with the baseline and run the Pandas check.
# $1: how many dead letters there must be on top of the baseline's.
check_results() {
  say "Results"
  # Equal tables would not be enough: after a second replay they are equal from the start.
  wait_for 120 everything_is_read
  local more=${1:-0} expected found
  expected=$(awk -v more="$more" '$1 == "dead_letters" { $2 += more } { print }' "$BASELINE")
  found=$(results)
  echo "$found"
  [ "$found" = "$expected" ] || fail "different from the baseline, which expects:
$expected
(for another SEED, STUDENT_ID or share, run baseline.sh with the same settings first)"
  echo "identical to the baseline, plus the $more dead letters expected on top"
  docker compose run --rm verify
}
