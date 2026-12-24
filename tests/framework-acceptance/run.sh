#!/usr/bin/env bash
# Shows that an Axon Framework 5 application, with nothing configured, has a command's events
# stored once: a handler that stops between its append and its answer is not run again when
# the command is sent again.
#
#   tests/framework-acceptance/run.sh
#
# Starts PostgreSQL in a container and a Lamport node from this checkout on ports of their
# own, plays the application in src/ against them, and removes both. Needs Docker, Java 21
# or later and Maven. The framework's update checker is turned off for the run.
set -euo pipefail

root="$(cd "$(dirname "$0")/../.." && pwd)"
here="$root/tests/framework-acceptance"
work="$root/target/framework-acceptance"
database="lamport-framework-acceptance-$$"
grpc="${LAMPORT_GRPC_PORT:-18124}"
rm -rf "$work" && mkdir -p "$work"

mvn -q -B -f "$here/pom.xml" package
cargo build --manifest-path "$root/Cargo.toml" -p lamport-server

node=""
handler=""
cleanup() {
  [[ -n "$handler" ]] && kill "$handler" 2>/dev/null || true
  [[ -n "$node" ]] && kill "$node" 2>/dev/null || true
  docker rm -f "$database" >/dev/null 2>&1 || true
}
trap cleanup EXIT

docker run -d --name "$database" -e POSTGRES_USER=lamport -e POSTGRES_PASSWORD=lamport \
  -e POSTGRES_DB=lamport -p 127.0.0.1::5432 postgres:18.7 >/dev/null
port="$(docker port "$database" 5432/tcp | head -1 | sed 's/.*://')"
until docker exec "$database" pg_isready -q -U lamport -d lamport -h 127.0.0.1; do sleep 1; done

LAMPORT_DATABASE_URL="postgres://lamport:lamport@127.0.0.1:$port/lamport" \
  LAMPORT_GRPC_PORT="$grpc" LAMPORT_HTTP_PORT="$((grpc + 900))" LAMPORT_METRICS_PORT="$((grpc + 1000))" \
  "$root/target/debug/lamport" >"$work/lamport.log" 2>&1 &
node=$!
curl -sf -X POST --retry 30 --retry-all-errors --retry-delay 1 \
  "http://localhost:$((grpc + 900))/v1/context/init" >/dev/null

application() {
  AXONIQ_UPDATE_CHECKER_DISABLED=true java -Daxoniq.update-checker.disabled=true \
    -Dservers="localhost:$grpc" -Dorg.slf4j.simpleLogger.defaultLogLevel=warn \
    -cp "$here/target/framework-acceptance-1.jar:$here/target/lib/*" check.Main "$@" 2>&1
}
handle() { # MODE LOG: starts a handler and waits until it is subscribed
  application "$1" >"$2" &
  handler=$!
  until grep -q READY "$2"; do sleep 1; done
}
send() { application send "$1" | grep -E '^(ANSWER|FAILED)'; }
stored() { docker exec "$database" psql -U lamport -d lamport -At -c "$1"; }
expect() { # WHAT ACTUAL EXPECTED
  if [[ "$2" == "$3" ]]; then echo "ok    $1"; else echo "FAIL  $1: got '$2', expected '$3'"; failed=1; fi
}
failed=0

handle handle-and-stop "$work/stopping.log"
expect "a handler that stops after its append: the sender is told the command is done" \
  "$(send order-1)" "ANSWER order-1 payload=null"
wait "$handler" 2>/dev/null || true
expect "its events are stored" "$(stored 'SELECT count(*) FROM dcb_events')" 1
expect "the append recorded the command" "$(stored 'SELECT id FROM commands WHERE answer IS NULL')" order-1

handle handle "$work/handling.log"
expect "the command sent again is answered" "$(send order-1)" "ANSWER order-1 payload=null"
expect "and is not handled again" "$(grep -c HANDLING "$work/handling.log" || true)" 0
expect "its events are stored once" "$(stored 'SELECT count(*) FROM dcb_events')" 1
expect "another command is handled" "$(send order-2)" "ANSWER order-2 payload=placed"
expect "sent again, it gets the same answer" "$(send order-2)" "ANSWER order-2 payload=placed"
expect "and was handled once" "$(grep -c HANDLING "$work/handling.log" || true)" 1
expect "with its events stored once" "$(stored 'SELECT count(*) FROM dcb_events')" 2

exit "$failed"
