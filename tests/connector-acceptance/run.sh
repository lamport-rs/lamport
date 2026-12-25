#!/usr/bin/env bash
# Runs the tests of the Java connector for Axon Server, all of them and unmodified, against one
# server image: Lamport's, or Axon Server's own to see what it does.
#
#   tests/connector-acceptance/run.sh [IMAGE] [-- MAVEN-ARGS...]
#
# IMAGE is the server under test: `lamport:connector-test` by default (build it
# with server/build.sh), or Axon Server, for example axoniq/axonserver:2026.1.6. Either runs
# as a single node. The connector is the submodule axonserver-connector-java, at the commit
# this repository pins; the script fetches it if it is missing. CONNECTOR_TESTS names the test
# classes to run instead of all, separated by commas.
# Reports go to target/connector-acceptance/results/<image>.
set -euo pipefail

root="$(cd "$(dirname "$0")/../.." && pwd)"
image="${1:-lamport:connector-test}"
shift || true
[[ "${1:-}" == "--" ]] && shift
only=()
[[ -n "${CONNECTOR_TESTS:-}" ]] && only=(-Dtest="$CONNECTOR_TESTS" -Dsurefire.failIfNoSpecifiedTests=false)

connector="$root/tests/connector-acceptance/axonserver-connector-java"
results="$root/target/connector-acceptance/results/$(echo "$image" | tr '/:' '__')"

if [[ ! -f "$connector/pom.xml" ]]; then
  git -C "$root" submodule update --init tests/connector-acceptance/axonserver-connector-java
fi
# Maven leaves the reports of earlier runs in place, and they would be taken for this run's.
rm -rf "$results" "$connector/target/surefire-reports" && mkdir -p "$results"

status=0
AXON_SERVER_IMAGE="$image" mvn -B -f "$connector/pom.xml" test \
  ${only[@]+"${only[@]}"} -Djacoco.skip=true "$@" \
  | tee "$results/console.log" || status=1
cp "$connector"/target/surefire-reports/*.{xml,txt} "$results/" 2>/dev/null || true
exit "$status"
